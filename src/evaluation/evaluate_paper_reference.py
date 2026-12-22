
import sys
import json
import time
import hashlib

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel


(
    input_uri,
    prediction_uri,
    model_uris_json,
    split_source,
    config_path,
    config_sha256,
    report_path
) = sys.argv[1:8]


def sha256(path):

    return hashlib.sha256(
        Path(path).read_bytes()
    ).hexdigest()


assert sha256(config_path) == config_sha256

config = json.loads(
    Path(config_path).read_text()
)

assert sha256(split_source) == (
    config["split_source_sha256"]
)

sys.path.insert(
    0, str(Path(split_source).parent)
)

from split_paper_reference import assign_paper_split

started = time.perf_counter()

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

KEYS = ["pickup_month", "region_id"]

LABELS = [0, 1, 2]
STATES = [0, 1, 2, -1, -2]

METHODS = [
    "LR_BASELINE",
    "REGIONAL_MAJORITY",
    "GLOBAL_MAJORITY"
]


def ratio(a, b):

    return a / b if b else None


def average(values):

    valid = [
        value for value in values
        if value is not None
    ]

    return sum(valid) / len(valid) if valid else None


def sum_if(condition, value="n"):

    return F.sum(
        F.when(
            condition, F.col(value)
        ).otherwise(0)
    )


def classification(matrix):

    total = sum(map(sum, matrix))

    correct = sum(
        matrix[i][i] for i in range(3)
    )

    classes = []

    for i in range(3):

        tp = matrix[i][i]

        support = sum(matrix[i])

        predicted = sum(
            row[i] for row in matrix
        )

        precision = ratio(tp, predicted)
        recall = ratio(tp, support)

        f1 = ratio(
            2 * tp,
            support + predicted
        ) if support else None

        classes.append({
            "label": i,
            "support": support,
            "predicted": predicted,
            "tp": tp,
            "fp": predicted - tp,
            "fn": support - tp,
            "precision": precision,
            "recall": recall,
            "f1": f1
        })

    return {
        "records": total,
        "correct": correct,
        "pickup_accuracy": ratio(correct, total),

        "macro_f1": average([
            row["f1"] for row in classes
        ]),

        "weighted_f1": ratio(
            sum(
                (row["f1"] or 0)
                * row["support"]
                for row in classes
            ),
            total
        ),

        "unknown_records": sum(
            row[3] for row in matrix
        ),

        "tie_records": sum(
            row[4] for row in matrix
        ),

        "per_class": classes,
        "confusion_matrix": matrix
    }


def dominant(columns):

    counts = [
        F.col(column) for column in columns
    ]

    maximum = F.greatest(*counts)

    winners = sum(
        (column == maximum).cast("int")
        for column in counts
    )

    result = F.when(maximum == 0, -1)

    result = result.when(winners > 1, -2)

    for i, column in enumerate(counts):

        result = result.when(
            column == maximum, i
        )

    return result.otherwise(-1)


try:

    assert spark.sparkContext.master == "yarn"

    # ==============================================
    # 2. Read frozen regional models
    # ==============================================

    models = spark.read.parquet(
        *json.loads(model_uris_json)
    )

    global_counts = (
        models.groupBy("pickup_month")
        .agg(*[
            F.sum(
                F.col("class_counts")[i]
            ).alias(f"class_{i}")

            for i in LABELS
        ])
        .collect()
    )

    global_labels = []

    for row in global_counts:

        counts = [
            row[f"class_{i}"]
            for i in LABELS
        ]

        maximum = max(counts)

        winners = [
            i for i, count in enumerate(counts)
            if count == maximum
        ]

        global_labels.append((
            row["pickup_month"],
            winners[0] if len(winners) == 1 else -2
        ))

    global_df = spark.createDataFrame(
        global_labels,
        "pickup_month string, global_prediction int"
    )

    model_meta = models.select(
        *KEYS,
        F.col("training_method").alias("model_method"),
        F.col("majority_label").alias("model_majority")
    )


    # ==============================================
    # 3. Verify exact test identity
    # ==============================================

    source = spark.read.parquet(input_uri).select(
        "record_id",
        *KEYS,
        "label"
    )

    expected = (
        assign_paper_split(
            source,
            seed=config["split_seed"]
        )
        .filter(F.col("paper_split") == "test")
        .select(
            "record_id",
            *KEYS,
            "label"
        )
        .withColumn("_expected", F.lit(1))
        .alias("e")
    )

    predictions = (
        spark.read.parquet(prediction_uri)
        .withColumn("_predicted", F.lit(1))
        .alias("p")
    )

    joined = expected.join(
        predictions,
        "record_id",
        "full_outer"
    )

    bad_metadata = (
        ~F.col("e.pickup_month").eqNullSafe(
            F.col("p.pickup_month")
        )
        | ~F.col("e.region_id").eqNullSafe(
            F.col("p.region_id")
        )
        | ~F.col("e.label").eqNullSafe(
            F.col("p.label")
        )
    )

    identity_status = (
        F.when(
            F.col("e._expected").isNull(),
            "UNEXPECTED"
        )
        .when(
            F.col("p._predicted").isNull(),
            "MISSING"
        )
        .when(
            bad_metadata,
            "METADATA_MISMATCH"
        )
        .otherwise("MATCHED")
    )

    verified = joined.select(

        F.coalesce(
            F.col("e.pickup_month"),
            F.col("p.pickup_month")
        ).alias("pickup_month"),

        F.coalesce(
            F.col("e.region_id"),
            F.col("p.region_id")
        ).alias("region_id"),

        F.col("e.label").alias("label"),

        F.col("p.prediction").alias("lr_prediction"),

        F.col(
            "p.regional_majority_prediction"
        ).alias("regional_prediction"),

        F.col("p.prediction_method").alias(
            "prediction_method"
        ),

        identity_status.alias("identity_status")
    )

    # Aggregate once before repeated metric calculations.

    cube = (
        verified.groupBy(
            *KEYS,
            "label",
            "lr_prediction",
            "regional_prediction",
            "prediction_method",
            "identity_status"
        )
        .agg(F.count("*").alias("n"))
        .persist(StorageLevel.DISK_ONLY)
    )

    identity = {
        row["identity_status"]: row["records"]

        for row in cube.groupBy(
            "identity_status"
        ).agg(
            F.sum("n").alias("records")
        ).collect()
    }

    assert identity == {
        "MATCHED": config["expected_test_records"]
    }, identity


    # ==============================================
    # 4. Verify model routing and majority fallback
    # ==============================================

    checked = (
        cube.join(model_meta, KEYS, "left")

        .join(
            F.broadcast(global_df),
            "pickup_month",
            "left"
        )
    )

    mismatch = (

        ~F.col("prediction_method").eqNullSafe(
            F.coalesce(
                F.col("model_method"),
                F.lit("NO_TRAIN_DATA")
            )
        )

        | ~F.col("regional_prediction").eqNullSafe(
            F.coalesce(
                F.col("model_majority"),
                F.lit(-1)
            )
        )

        | (
            F.col("prediction_method").isin(
                "SINGLE_CLASS",
                "FIT_FAILURE",
                "NO_TRAIN_DATA"
            )

            & ~F.col("lr_prediction").eqNullSafe(
                F.col("regional_prediction")
            )
        )

        | F.col("global_prediction").isNull()

        | F.col("lr_prediction").isNull()
        | ~F.col("lr_prediction").isin(*STATES)
    )

    routing_check = checked.agg(

        F.sum("n").alias("records"),

        sum_if(
            mismatch
        ).alias("mismatched_records")

    ).first().asDict()

    assert routing_check["records"] == (
        config["expected_test_records"]
    )

    assert routing_check["mismatched_records"] == 0


    # ==============================================
    # 5. Build common evaluation population
    # ==============================================

    long_cube = (
        checked.select(

            *KEYS,

            "label",
            "n",
            "prediction_method",

            F.explode(
                F.array(

                    F.struct(
                        F.lit("LR_BASELINE").alias("method"),
                        F.col("lr_prediction").alias("pred")
                    ),

                    F.struct(
                        F.lit("REGIONAL_MAJORITY").alias("method"),
                        F.col("regional_prediction").alias("pred")
                    ),

                    F.struct(
                        F.lit("GLOBAL_MAJORITY").alias("method"),
                        F.col("global_prediction").alias("pred")
                    )
                )
            ).alias("evaluation")
        )

        .select(
            *KEYS,
            "label",
            "n",
            "prediction_method",
            "evaluation.method",
            "evaluation.pred"
        )

        .persist(StorageLevel.DISK_ONLY)
    )


    # ==============================================
    # 6. Confusion matrices
    # ==============================================

    confusion_rows = [

        row.asDict()

        for row in long_cube.groupBy(
            "pickup_month",
            "method",
            "label",
            "pred"
        ).agg(
            F.sum("n").alias("records")
        ).collect()
    ]

    matrices = {}

    for row in confusion_rows:

        key = (
            row["pickup_month"],
            row["method"]
        )

        matrix = matrices.setdefault(
            key, [[0] * 5 for _ in range(3)]
        )

        matrix[
            LABELS.index(row["label"])
        ][
            STATES.index(row["pred"])
        ] += row["records"]


    # ==============================================
    # 7. Accuracy and dominant service per region
    # ==============================================

    regions = (
        long_cube.groupBy(
            *KEYS,
            "method",
            "prediction_method"
        ).agg(

            F.sum("n").alias("records"),

            sum_if(
                F.col("label") == F.col("pred")
            ).alias("correct"),

            sum_if(
                F.col("pred").isin(*LABELS)
            ).alias("covered"),

            *[
                sum_if(
                    F.col("label") == i
                ).alias(f"actual_{i}")

                for i in LABELS
            ],

            *[
                sum_if(
                    F.col("pred") == i
                ).alias(f"predicted_{i}")

                for i in LABELS
            ]
        )

        .withColumn(
            "accuracy",
            F.col("correct") / F.col("records")
        )

        .withColumn(
            "covered_accuracy",
            F.when(
                F.col("covered") > 0,
                F.col("correct") / F.col("covered")
            )
        )

        .withColumn(
            "actual_dominant",
            dominant([
                f"actual_{i}" for i in LABELS
            ])
        )

        .withColumn(
            "predicted_dominant",
            dominant([
                f"predicted_{i}" for i in LABELS
            ])
        )

        .persist(StorageLevel.DISK_ONLY)
    )

    actual_unique = F.col(
        "actual_dominant"
    ).isin(*LABELS)

    predicted_unique = F.col(
        "predicted_dominant"
    ).isin(*LABELS)

    dominant_correct = (
        actual_unique

        & (
            F.col("actual_dominant")
            == F.col("predicted_dominant")
        )
    )

    regional_summary = [

        row.asDict()

        for row in regions.groupBy(
            "pickup_month", "method"
        ).agg(

            F.count("*").alias("regions"),

            F.sum("records").alias("records"),

            F.sum("correct").alias("correct"),

            F.avg("accuracy").alias(
                "mean_region_accuracy"
            ),

            F.avg("covered_accuracy").alias(
                "covered_mean_region_accuracy"
            ),

            F.sum(
                "covered"
            ).alias("covered_records"),

            F.sum(
                (F.col("covered") > 0).cast("long")
            ).alias("covered_regions"),

            F.sum(
                actual_unique.cast("long")
            ).alias("actual_unique_regions"),

            F.sum(
                predicted_unique.cast("long")
            ).alias("predicted_unique_regions"),

            F.sum(
                dominant_correct.cast("long")
            ).alias("dominant_correct"),

            F.sum(
                (
                    actual_unique & predicted_unique
                ).cast("long")
            ).alias("dominant_covered"),

            F.avg(
                F.when(
                    F.col("prediction_method")
                    != "NO_TRAIN_DATA",
                    F.col("accuracy")
                )
            ).alias("overlap_mean_region_accuracy"),

            F.avg(
                F.when(
                    F.col("prediction_method").isin(
                        "LR", "LR_ITERATION_LIMIT"
                    ),
                    F.col("accuracy")
                )
            ).alias("lr_only_mean_region_accuracy")

        ).collect()
    ]


    # ==============================================
    # 8. Monthly metrics
    # ==============================================

    monthly = {}

    for row in regional_summary:

        month = row["pickup_month"]
        method = row["method"]

        matrix = matrices[(month, method)]

        metrics = classification(matrix)

        assert metrics["records"] == row["records"]

        assert metrics["correct"] == row["correct"]

        assert row["records"] == (
            config["expected_test_monthly"][month]
        )

        assert row["regions"] == (
            config["expected_test_regions_monthly"][month]
        )

        metrics.update(row)

        metrics.update({

            "pickup_prediction_coverage": ratio(
                row["covered_records"],
                row["records"]
            ),

            "region_prediction_coverage": ratio(
                row["covered_regions"],
                row["regions"]
            ),

            "dominant_region_agreement": ratio(
                row["dominant_correct"],
                row["actual_unique_regions"]
            ),

            "covered_dominant_agreement": ratio(
                row["dominant_correct"],
                row["dominant_covered"]
            ),

            "dominant_unique_coverage": ratio(
                row["predicted_unique_regions"],
                row["regions"]
            )
        })

        monthly.setdefault(
            month, {}
        )[method] = metrics

    assert len(monthly) == 6

    assert all(
        set(methods) == set(METHODS)
        for methods in monthly.values()
    )


    # ==============================================
    # 9. Six-month metrics
    # ==============================================

    overall = {}

    for method in METHODS:

        rows = [
            monthly[month][method]
            for month in sorted(monthly)
        ]

        pooled_matrix = [

            [
                sum(
                    row["confusion_matrix"][i][j]
                    for row in rows
                )

                for j in range(5)
            ]

            for i in range(3)
        ]

        metrics = classification(pooled_matrix)

        assert metrics["records"] == (
            config["expected_test_records"]
        )

        def total(field):

            return sum(
                row[field] for row in rows
            )

        # Paper-style metric:
        # unweighted region mean per month,
        # then unweighted mean over six months.

        for field in [

            "mean_region_accuracy",
            "covered_mean_region_accuracy",
            "overlap_mean_region_accuracy",
            "lr_only_mean_region_accuracy"

        ]:

            metrics[field] = average([
                row[field] for row in rows
            ])

        metrics.update({

            "regions": total("regions"),

            "pickup_prediction_coverage": ratio(
                total("covered_records"),
                total("records")
            ),

            "region_prediction_coverage": ratio(
                total("covered_regions"),
                total("regions")
            ),

            "dominant_region_agreement": ratio(
                total("dominant_correct"),
                total("actual_unique_regions")
            ),

            "covered_dominant_agreement": ratio(
                total("dominant_correct"),
                total("dominant_covered")
            ),

            "dominant_unique_coverage": ratio(
                total("predicted_unique_regions"),
                total("regions")
            ),

            "actual_dominant_ties": (
                total("regions")
                - total("actual_unique_regions")
            )
        })

        overall[method] = metrics


    # ==============================================
    # 10. Performance by actual training method
    # ==============================================

    method_breakdown = [

        row.asDict()

        for row in regions.filter(
            F.col("method") == "LR_BASELINE"
        ).groupBy(
            "pickup_month",
            "prediction_method"
        ).agg(

            F.count("*").alias("regions"),

            F.sum("records").alias("records"),

            F.sum("correct").alias("correct"),

            F.sum("accuracy").alias(
                "region_accuracy_sum"
            )

        ).collect()
    ]

    report = {
        "status": "PASS",
        "source_run_id": config["source_run_id"],
        "configuration_sha256": config_sha256,
        "application_id": spark.sparkContext.applicationId,
        "test_identity": identity,
        "model_routing": routing_check,
        "monthly": monthly,
        "overall": overall,
        "method_breakdown": method_breakdown,
        "confusion_true_labels": LABELS,
        "confusion_prediction_states": STATES,
        "retraining": False,
        "hyperparameter_changes": False,
        "execution_seconds": time.perf_counter() - started
    }

    with Path(report_path).open("x") as f:

        json.dump(
            report,
            f,
            indent=2,
            allow_nan=False
        )

    regions.unpersist()
    long_cube.unpersist()
    cube.unpersist()

    print("PAPER_EVALUATION=PASS", flush=True)

finally:

    spark.stop()
