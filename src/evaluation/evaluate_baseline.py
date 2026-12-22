
"""Task 12 — Official evaluation of the frozen LR baseline."""

import sys
import json
import time
import hashlib

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark import StorageLevel


(
    prediction_uri,
    model_uris_json,
    input_uri,
    config_path,
    config_sha256,
    report_path
) = sys.argv[1:7]

started = time.perf_counter()

assert hashlib.sha256(
    Path(config_path).read_bytes()
).hexdigest() == config_sha256

config = json.loads(
    Path(config_path).read_text()
)

model_uris = json.loads(model_uris_json)

MONTHS = config["months"]
KEYS = ["pickup_month", "region_id"]

LABELS = [0, 1, 2]
STATES = config["prediction_states"]

METHODS = {
    "LR_BASELINE": "prediction",
    "REGIONAL_MAJORITY": "regional_majority_prediction",
    "GLOBAL_MAJORITY": "global_majority_prediction"
}

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ==================================================
# 1. Metric utilities
# ==================================================

def ratio(numerator, denominator):

    return (
        numerator / denominator
        if denominator > 0
        else None
    )


def dominant(columns):

    maximum = F.greatest(*columns)

    ties = sum(
        (column == maximum).cast("int")
        for column in columns
    )

    return (
        F.when(maximum == 0, F.lit(-1))
        .when(ties > 1, F.lit(-2))
        .when(columns[0] == maximum, F.lit(0))
        .when(columns[1] == maximum, F.lit(1))
        .otherwise(F.lit(2))
    )


def classification_metrics(matrix):

    total = sum(
        sum(row) for row in matrix
    )

    correct = sum(
        matrix[i][i] for i in LABELS
    )

    per_class = []

    for i in LABELS:

        tp = matrix[i][i]

        support = sum(matrix[i])

        predicted = sum(
            matrix[j][i] for j in LABELS
        )

        fp = predicted - tp
        fn = support - tp

        precision = ratio(tp, tp + fp)
        recall = ratio(tp, tp + fn)
        f1 = ratio(2 * tp, 2 * tp + fp + fn)

        per_class.append({
            "label": i,
            "support": support,
            "predicted": predicted,
            "tp": tp,
            "fp": fp,
            "fn": fn,
            "precision": precision,
            "recall": recall,
            "f1": f1
        })

    supported = [
        row for row in per_class
        if row["support"] > 0
    ]

    macro_f1 = ratio(
        sum(row["f1"] for row in supported),
        len(supported)
    )

    weighted_f1 = ratio(
        sum(
            row["f1"] * row["support"]
            for row in supported
        ),
        total
    )

    unknown = sum(
        row[STATES.index(-1)] for row in matrix
    )

    ties = sum(
        row[STATES.index(-2)] for row in matrix
    )

    return {
        "records": total,
        "correct": correct,
        "pickup_accuracy": ratio(correct, total),
        "macro_f1": macro_f1,
        "weighted_f1": weighted_f1,
        "macro_supported_classes": len(supported),
        "unknown_records": unknown,
        "tie_records": ties,
        "pickup_prediction_coverage": ratio(
            total - unknown - ties, total
        ),
        "confusion_matrix": matrix,
        "per_class": per_class
    }


try:

    assert spark.sparkContext.master == "yarn"

    # ==================================================
    # 2. Load frozen predictions and trained models
    # ==================================================

    predictions = spark.read.parquet(
        prediction_uri
    )

    models = (
        spark.read.parquet(*model_uris)
        .select(
            *KEYS,
            "train_records",
            "class_counts",
            "training_method",
            "majority_label"
        )
    )


    # ==================================================
    # 3. Verify prediction identity against Task 10
    # ==================================================

    source_test = (
        spark.read
        .option("basePath", input_uri)
        .parquet(
            input_uri + "/pickup_month=*/split=test"
        )
        .select("record_id", *KEYS, "label")
        .withColumn("_source_present", F.lit(1))
    )

    predicted_test = (
        predictions
        .select("record_id", *KEYS, "label")
        .withColumn("_prediction_present", F.lit(1))
    )

    identity = (
        source_test.alias("s")
        .join(
            predicted_test.alias("p"),
            "record_id",
            "full"
        )
        .agg(

            F.count("*").alias("joined_records"),

            F.sum(
                F.col("s._source_present")
                .isNull().cast("long")
            ).alias("unexpected_predictions"),

            F.sum(
                F.col("p._prediction_present")
                .isNull().cast("long")
            ).alias("missing_predictions"),

            F.sum(
                (
                    ~F.col("s.pickup_month").eqNullSafe(
                        F.col("p.pickup_month")
                    )
                    | ~F.col("s.region_id").eqNullSafe(
                        F.col("p.region_id")
                    )
                    | ~F.col("s.label").eqNullSafe(
                        F.col("p.label")
                    )
                ).cast("long")
            ).alias("metadata_mismatches")

        ).first().asDict()
    )

    assert identity["joined_records"] == (
        config["expected_test_records"]
    )

    assert identity["unexpected_predictions"] == 0
    assert identity["missing_predictions"] == 0
    assert identity["metadata_mismatches"] == 0

    print("TEST_IDENTITY_CHECK=PASS", flush=True)


    # ==================================================
    # 4. Derive monthly global majority from train only
    # ==================================================

    monthly_train = (
        models.groupBy("pickup_month")
        .agg(

            F.sum("train_records").alias("train_records"),

            F.count("*").alias("train_regions"),

            F.sum(
                (F.col("training_method") == "LR")
                .cast("long")
            ).alias("lr_models"),

            *[
                F.sum(
                    F.col("class_counts")[i]
                ).alias(f"class_{i}")
                for i in LABELS
            ]
        )
        .withColumn(
            "global_majority_prediction",
            dominant([
                F.col(f"class_{i}")
                for i in LABELS
            ])
        )
    )

    train_summary = [
        row.asDict()
        for row in monthly_train.collect()
    ]

    train_summary.sort(
        key=lambda row: row["pickup_month"]
    )

    assert [
        row["pickup_month"]
        for row in train_summary
    ] == MONTHS

    assert sum(
        row["train_records"]
        for row in train_summary
    ) == config["expected_train_records"]

    assert all(
        sum(row[f"class_{i}"] for i in LABELS)
        == row["train_records"]
        for row in train_summary
    )

    data = predictions.join(
        F.broadcast(
            monthly_train.select(
                "pickup_month",
                "global_majority_prediction"
            )
        ),
        "pickup_month",
        "inner"
    )


    # ==================================================
    # 5. Build compact evaluation cube
    # ==================================================

    cube = (
        data.groupBy(
            *KEYS,
            "label",
            "prediction_method",
            *METHODS.values()
        )
        .count()
        .persist(StorageLevel.DISK_ONLY)
    )

    cube_summary = cube.agg(
        F.sum("count").alias("records"),

        F.sum(
            F.when(
                F.col("label").isNull()
                | ~F.col("label").isin(*LABELS)
                | F.col("prediction_method").isNull(),
                F.col("count")
            ).otherwise(0)
        ).alias("invalid_records"),

        *[
            F.sum(
                F.when(
                    F.col(column).isNull()
                    | ~F.col(column).isin(*STATES),
                    F.col("count")
                ).otherwise(0)
            ).alias(f"invalid_{method}")
            for method, column in METHODS.items()
        ]
    ).first().asDict()

    assert cube_summary["records"] == (
        config["expected_test_records"]
    )

    assert all(
        value == 0
        for key, value in cube_summary.items()
        if key.startswith("invalid")
    )


    # ==================================================
    # 6. Region-level metrics
    # ==================================================

    region_expressions = [

        F.sum("count").alias("test_records"),

        F.first("prediction_method").alias(
            "prediction_method"
        ),

        F.countDistinct("prediction_method").alias(
            "method_count"
        ),

        *[
            F.sum(
                F.when(
                    F.col("label") == i,
                    F.col("count")
                ).otherwise(0)
            ).alias(f"actual_{i}")
            for i in LABELS
        ]
    ]

    for method, column in METHODS.items():

        region_expressions.extend([

            F.sum(
                F.when(
                    F.col("label") == F.col(column),
                    F.col("count")
                ).otherwise(0)
            ).alias(f"{method}_correct"),

            F.sum(
                F.when(
                    F.col(column).isin(*LABELS),
                    F.col("count")
                ).otherwise(0)
            ).alias(f"{method}_covered")
        ])

        for i in LABELS:

            region_expressions.append(
                F.sum(
                    F.when(
                        F.col(column) == i,
                        F.col("count")
                    ).otherwise(0)
                ).alias(f"{method}_pred_{i}")
            )

    regions = (
        cube.groupBy(*KEYS)
        .agg(*region_expressions)
        .withColumn(
            "actual_dominant",
            dominant([
                F.col(f"actual_{i}")
                for i in LABELS
            ])
        )
    )

    for method in METHODS:

        correct = F.col(f"{method}_correct")
        covered = F.col(f"{method}_covered")

        regions = (
            regions.withColumn(
                f"{method}_accuracy",
                correct / F.col("test_records")
            )
            .withColumn(
                f"{method}_covered_accuracy",
                F.when(
                    covered > 0,
                    correct / covered
                )
            )
            .withColumn(
                f"{method}_dominant",
                dominant([
                    F.col(f"{method}_pred_{i}")
                    for i in LABELS
                ])
            )
        )

    regions = regions.persist(
        StorageLevel.DISK_ONLY
    )

    assert regions.filter(
        F.col("method_count") != 1
    ).count() == 0


    # ==================================================
    # 7. Monthly region-level aggregation
    # ==================================================

    monthly_expressions = [

        F.count("*").alias("test_regions"),

        F.sum("test_records").alias("test_records"),

        F.sum(
            (F.col("prediction_method") == "LR")
            .cast("long")
        ).alias("lr_test_regions"),

        F.sum(
            F.when(
                F.col("prediction_method") == "LR",
                F.col("test_records")
            ).otherwise(0)
        ).alias("lr_test_records"),

        F.sum(
            (F.col("prediction_method") == "NO_TRAIN_DATA")
            .cast("long")
        ).alias("test_only_regions"),

        F.sum(
            (F.col("actual_dominant") == -2)
            .cast("long")
        ).alias("actual_dominant_ties"),

        F.sum(
            F.col("actual_dominant")
            .isin(*LABELS).cast("long")
        ).alias("actual_unique_dominant_regions"),

        F.avg(
            F.when(
                F.col("prediction_method") == "LR",
                F.col("LR_BASELINE_accuracy")
            )
        ).alias("lr_only_mean_region_accuracy")
    ]

    for method in METHODS:

        predicted = F.col(
            f"{method}_dominant"
        )

        actual = F.col("actual_dominant")

        actual_unique = actual.isin(*LABELS)
        predicted_unique = predicted.isin(*LABELS)

        correct_dominant = (
            actual_unique & (actual == predicted)
        )

        monthly_expressions.extend([

            F.avg(
                f"{method}_accuracy"
            ).alias(
                f"{method}_mean_region_accuracy"
            ),

            F.avg(
                f"{method}_covered_accuracy"
            ).alias(
                f"{method}_covered_mean_region_accuracy"
            ),

            F.sum(
                (
                    F.col(f"{method}_covered") > 0
                ).cast("long")
            ).alias(f"{method}_covered_regions"),

            F.sum(
                correct_dominant.cast("long")
            ).alias(f"{method}_dominant_correct"),

            F.sum(
                (
                    actual_unique & predicted_unique
                ).cast("long")
            ).alias(f"{method}_dominant_covered"),

            F.sum(
                predicted_unique.cast("long")
            ).alias(f"{method}_unique_dominant_regions"),

            F.sum(
                (predicted == -2).cast("long")
            ).alias(f"{method}_dominant_ties"),

            F.sum(
                (predicted == -1).cast("long")
            ).alias(f"{method}_dominant_unknown")
        ])

    monthly_regions = [
        row.asDict()
        for row in regions.groupBy(
            "pickup_month"
        ).agg(
            *monthly_expressions
        ).collect()
    ]

    monthly_regions.sort(
        key=lambda row: row["pickup_month"]
    )

    assert {
        row["pickup_month"]: row["test_records"]
        for row in monthly_regions
    } == config["expected_test_monthly"]


    # ==================================================
    # 8. Confusion matrices — 3 true × 5 predicted
    # ==================================================

    confusion_parts = []

    for method, column in METHODS.items():

        part = cube.select(
            "pickup_month",
            "label",
            F.lit(method).alias("method"),
            F.col(column).alias("predicted"),
            "count"
        )

        confusion_parts.append(part)

    confusion = confusion_parts[0]

    for part in confusion_parts[1:]:

        confusion = confusion.unionByName(part)

    confusion_rows = (
        confusion.groupBy(
            "pickup_month",
            "method",
            "label",
            "predicted"
        )
        .agg(
            F.sum("count").alias("records")
        )
        .collect()
    )

    matrices = {
        month: {
            method: [[0] * 5 for _ in LABELS]
            for method in METHODS
        }
        for month in MONTHS
    }

    for row in confusion_rows:

        matrices[
            row["pickup_month"]
        ][
            row["method"]
        ][
            row["label"]
        ][
            STATES.index(row["predicted"])
        ] = row["records"]


    # ==================================================
    # 9. Fallback distribution
    # ==================================================

    fallback_rows = [
        row.asDict()
        for row in regions.groupBy(
            "pickup_month",
            "prediction_method"
        ).agg(

            F.count("*").alias("regions"),

            F.sum("test_records").alias("records"),

            F.sum(
                "LR_BASELINE_correct"
            ).alias("correct"),

            F.avg(
                "LR_BASELINE_accuracy"
            ).alias("mean_region_accuracy")

        ).collect()
    ]

    fallback_rows.sort(
        key=lambda row: (
            row["pickup_month"],
            row["prediction_method"]
        )
    )


    # ==================================================
    # 10. Monthly metrics
    # ==================================================

    train_by_month = {
        row["pickup_month"]: row
        for row in train_summary
    }

    monthly_results = []

    for row in monthly_regions:

        month = row["pickup_month"]
        train = train_by_month[month]

        overlapping_regions = (
            row["test_regions"]
            - row["test_only_regions"]
        )

        train_only_regions = (
            train["train_regions"]
            - overlapping_regions
        )

        assert train_only_regions >= 0

        monthly_result = {
            "pickup_month": month,
            "train_records": train["train_records"],
            "train_regions": train["train_regions"],
            "train_class_counts": [
                train[f"class_{i}"] for i in LABELS
            ],
            "global_majority_label": (
                train["global_majority_prediction"]
            ),
            "test_records": row["test_records"],
            "test_regions": row["test_regions"],
            "train_only_regions": train_only_regions,
            "test_only_regions": row["test_only_regions"],
            "overlapping_regions": overlapping_regions,
            "lr_models": train["lr_models"],
            "lr_model_coverage": ratio(
                train["lr_models"],
                train["train_regions"]
            ),
            "lr_test_regions": row["lr_test_regions"],
            "lr_test_records": row["lr_test_records"],
            "lr_pickup_coverage": ratio(
                row["lr_test_records"],
                row["test_records"]
            ),
            "actual_dominant_ties": (
                row["actual_dominant_ties"]
            ),
            "actual_unique_dominant_regions": (
                row["actual_unique_dominant_regions"]
            ),
            "lr_only_mean_region_accuracy": (
                row["lr_only_mean_region_accuracy"]
            ),
            "methods": {}
        }

        for method in METHODS:

            result = classification_metrics(
                matrices[month][method]
            )

            assert result["records"] == (
                row["test_records"]
            )

            result.update({

                "mean_region_accuracy":
                    row[f"{method}_mean_region_accuracy"],

                "covered_mean_region_accuracy":
                    row[f"{method}_covered_mean_region_accuracy"],

                "covered_regions":
                    row[f"{method}_covered_regions"],

                "region_prediction_coverage": ratio(
                    row[f"{method}_covered_regions"],
                    row["test_regions"]
                ),

                "dominant_correct":
                    row[f"{method}_dominant_correct"],

                "dominant_covered":
                    row[f"{method}_dominant_covered"],

                "dominant_region_agreement": ratio(
                    row[f"{method}_dominant_correct"],
                    row["actual_unique_dominant_regions"]
                ),

                "covered_dominant_agreement": ratio(
                    row[f"{method}_dominant_correct"],
                    row[f"{method}_dominant_covered"]
                ),

                "unique_dominant_regions":
                    row[f"{method}_unique_dominant_regions"],

                "dominant_unique_coverage": ratio(
                    row[f"{method}_unique_dominant_regions"],
                    row["test_regions"]
                ),

                "dominant_ties":
                    row[f"{method}_dominant_ties"],

                "dominant_unknown":
                    row[f"{method}_dominant_unknown"]
            })

            monthly_result["methods"][method] = result

        monthly_results.append(monthly_result)


    # ==================================================
    # 11. Six-month official and pooled metrics
    # ==================================================

    total_test = sum(
        row["test_records"]
        for row in monthly_results
    )

    total_regions = sum(
        row["test_regions"]
        for row in monthly_results
    )

    total_train_regions = sum(
        row["train_regions"]
        for row in monthly_results
    )

    total_lr_models = sum(
        row["lr_models"]
        for row in monthly_results
    )

    total_lr_records = sum(
        row["lr_test_records"]
        for row in monthly_results
    )

    actual_unique_total = sum(
        row["actual_unique_dominant_regions"]
        for row in monthly_results
    )

    overall = {
        "months": len(monthly_results),
        "test_records": total_test,
        "test_regions": total_regions,
        "train_regions": total_train_regions,
        "lr_models": total_lr_models,
        "lr_model_coverage": ratio(
            total_lr_models, total_train_regions
        ),
        "lr_test_records": total_lr_records,
        "lr_pickup_coverage": ratio(
            total_lr_records, total_test
        ),
        "train_only_regions": sum(
            row["train_only_regions"]
            for row in monthly_results
        ),
        "test_only_regions": sum(
            row["test_only_regions"]
            for row in monthly_results
        ),
        "actual_dominant_ties": sum(
            row["actual_dominant_ties"]
            for row in monthly_results
        ),
        "actual_unique_dominant_regions": actual_unique_total,
        "lr_only_mean_region_accuracy": (
            sum(
                row["lr_only_mean_region_accuracy"]
                for row in monthly_results
            ) / len(MONTHS)
        ),
        "methods": {}
    }

    assert total_test == config["expected_test_records"]

    for method in METHODS:

        pooled_matrix = [
            [
                sum(
                    matrices[month][method][i][j]
                    for month in MONTHS
                )
                for j in range(5)
            ]
            for i in LABELS
        ]

        result = classification_metrics(
            pooled_matrix
        )

        values = [
            row["methods"][method]
            for row in monthly_results
        ]

        # Primary paper-comparable metric:
        # each month has equal weight.

        result["mean_region_accuracy"] = (
            sum(
                item["mean_region_accuracy"]
                for item in values
            ) / len(MONTHS)
        )

        covered_monthly = [
            item["covered_mean_region_accuracy"]
            for item in values
            if item["covered_mean_region_accuracy"] is not None
        ]

        result["covered_mean_region_accuracy"] = ratio(
            sum(covered_monthly),
            len(covered_monthly)
        )

        result["covered_months"] = len(
            covered_monthly
        )

        result["pooled_region_accuracy"] = (
            sum(
                row["test_regions"]
                * row["methods"][method][
                    "mean_region_accuracy"
                ]
                for row in monthly_results
            ) / total_regions
        )

        for field in [
            "covered_regions",
            "dominant_correct",
            "dominant_covered",
            "unique_dominant_regions",
            "dominant_ties",
            "dominant_unknown"
        ]:

            result[field] = sum(
                item[field] for item in values
            )

        result["region_prediction_coverage"] = ratio(
            result["covered_regions"],
            total_regions
        )

        result["dominant_region_agreement"] = ratio(
            result["dominant_correct"],
            actual_unique_total
        )

        result["covered_dominant_agreement"] = ratio(
            result["dominant_correct"],
            result["dominant_covered"]
        )

        result["dominant_unique_coverage"] = ratio(
            result["unique_dominant_regions"],
            total_regions
        )

        overall["methods"][method] = result


    # ==================================================
    # 12. Final validation and report
    # ==================================================

    assert len(monthly_results) == 6

    assert sum(
        row["records"] for row in fallback_rows
    ) == total_test

    assert sum(
        row["regions"] for row in fallback_rows
    ) == total_regions

    for method, result in overall["methods"].items():

        assert result["records"] == total_test

        assert 0 <= result["mean_region_accuracy"] <= 1
        assert 0 <= result["pickup_accuracy"] <= 1

        assert (
            result["unique_dominant_regions"]
            + result["dominant_ties"]
            + result["dominant_unknown"]
            == total_regions
        )

    assert (
        overall["actual_unique_dominant_regions"]
        + overall["actual_dominant_ties"]
        == total_regions
    )

    report = {
        "status": "PASS",
        "source_run_id": config["source_run_id"],
        "configuration_sha256": config_sha256,
        "application_id": spark.sparkContext.applicationId,
        "evaluation_population": "FULL_FIXED_TEST",
        "primary_metric": "MEAN_REGION_ACCURACY",
        "confusion_true_labels": LABELS,
        "confusion_predicted_states": STATES,
        "test_identity_check": identity,
        "monthly": monthly_results,
        "overall": overall,
        "fallback_distribution": fallback_rows,
        "retraining": False,
        "hyperparameter_changes": False,
        "evaluation_seconds": (
            time.perf_counter() - started
        )
    }

    with Path(report_path).open(
        "x", encoding="utf-8"
    ) as f:

        json.dump(
            report,
            f,
            indent=2,
            allow_nan=False
        )

    print("OFFICIAL_EVALUATION=PASS", flush=True)

finally:

    spark.stop()
