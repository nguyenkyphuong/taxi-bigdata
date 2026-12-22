
"""Official prediction for the paper-style adapted LR."""

import sys
import json
import time
import hashlib

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


(
    input_uri,
    model_uris_json,
    split_source,
    core_source,
    config_path,
    config_sha256,
    output_uri,
    report_path
) = sys.argv[1:9]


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

assert sha256(core_source) == (
    config["core_sha256"]
)

sys.path.insert(
    0,
    str(Path(split_source).parent)
)

from split_paper_reference import assign_paper_split

started = time.perf_counter()

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

sc = spark.sparkContext

assert sc.master == "yarn"

sc.addPyFile(core_source)

KEYS = ["pickup_month", "region_id"]

SCHEMA = """
    record_id string,
    pickup_month string,
    region_id string,
    label int,
    prediction int,
    regional_majority_prediction int,
    prediction_method string
"""

COLUMNS = [
    "record_id",
    "pickup_month",
    "region_id",
    "label",
    "prediction",
    "regional_majority_prediction",
    "prediction_method"
]


def predict_region(test_pdf, model_pdf):

    import numpy as np
    import pandas as pd

    from pyspark import SparkFiles

    from paper_lr_core import predict_paper_lr

    assert sha256(
        SparkFiles.get("paper_lr_core.py")
    ) == config["core_sha256"]

    if len(test_pdf) == 0:

        return pd.DataFrame(columns=COLUMNS)

    assert len(model_pdf) <= 1

    assert (
        test_pdf["paper_split"] == "test"
    ).all()

    n = len(test_pdf)

    X = test_pdf[
        ["pickup_latitude", "pickup_longitude"]
    ].to_numpy(dtype=np.float64)

    assert np.isfinite(X).all()

    # Test-only region.

    if len(model_pdf) == 0:

        predictions = np.full(
            n, -1, dtype=np.int32
        )

        majority = -1
        method = "NO_TRAIN_DATA"

    else:

        row = model_pdf.iloc[0]

        majority = int(row["majority_label"])
        method = str(row["training_method"])

        assert majority in [0, 1, 2, -2]

        if method in ("LR", "LR_ITERATION_LIMIT"):

            model = json.loads(
                row["model_json"]
            )

            assert model["finite"]

            assert model["fit_intercept"] is False

            if method == "LR":

                assert model["optimizer_success"]

            else:

                assert model["optimizer_status"] == 1

            predictions = predict_paper_lr(
                X, model
            ).astype(np.int32)

        elif method in (
            "SINGLE_CLASS",
            "FIT_FAILURE"
        ):

            predictions = np.full(
                n,
                majority,
                dtype=np.int32
            )

        else:

            raise ValueError(
                f"Unexpected training method: {method}"
            )

    assert len(predictions) == n

    assert np.isin(
        predictions,
        [0, 1, 2, -1, -2]
    ).all()

    output = test_pdf[
        [
            "record_id",
            "pickup_month",
            "region_id",
            "label"
        ]
    ].copy()

    output["prediction"] = predictions

    output["regional_majority_prediction"] = (
        np.full(n, majority, dtype=np.int32)
    )

    output["prediction_method"] = method

    return output[COLUMNS]


try:

    # ==============================================
    # 5. Reconstruct the frozen new test population
    # ==============================================

    source = (
        spark.read.parquet(input_uri)
        .select(
            *KEYS,
            "record_id",
            "pickup_latitude",
            "pickup_longitude",
            "label"
        )
    )

    test = (
        assign_paper_split(
            source,
            seed=config["split_seed"]
        )
        .filter(
            F.col("paper_split") == "test"
        )
    )

    models = (
        spark.read.parquet(
            *json.loads(model_uris_json)
        )
        .select(
            *KEYS,
            "training_method",
            "majority_label",
            "model_json"
        )
    )

    predictions = (
        test.groupBy(*KEYS)
        .cogroup(
            models.groupBy(*KEYS)
        )
        .applyInPandas(
            predict_region,
            schema=SCHEMA
        )
    )

    predictions.write.mode(
        "errorifexists"
    ).partitionBy(
        "pickup_month"
    ).parquet(output_uri)

    stored = spark.read.parquet(output_uri)


    # ==============================================
    # 6. Validate persisted predictions
    # ==============================================

    invalid = (
        F.col("record_id").isNull()
        | F.col("region_id").isNull()
        | F.col("label").isNull()
        | ~F.col("label").isin(0, 1, 2)
        | F.col("prediction").isNull()
        | ~F.col("prediction").isin(0, 1, 2, -1, -2)
        | F.col("regional_majority_prediction").isNull()
        | ~F.col("regional_majority_prediction").isin(
            0, 1, 2, -1, -2
        )
        | F.col("prediction_method").isNull()
        | ~F.col("prediction_method").isin(
            "LR",
            "LR_ITERATION_LIMIT",
            "SINGLE_CLASS",
            "FIT_FAILURE",
            "NO_TRAIN_DATA"
        )
    )

    monthly = [
        row.asDict()
        for row in stored.groupBy("pickup_month").agg(

            F.count("*").alias("records"),

            F.countDistinct(
                "record_id"
            ).alias("unique_records"),

            F.countDistinct(
                "region_id"
            ).alias("test_regions"),

            F.sum(
                F.when(invalid, 1).otherwise(0)
            ).alias("invalid_records"),

            F.sum(
                (
                    F.col("prediction") == -1
                ).cast("long")
            ).alias("unknown_records"),

            F.sum(
                (
                    F.col("prediction") == -2
                ).cast("long")
            ).alias("tie_records")

        ).collect()
    ]

    monthly.sort(
        key=lambda row: row["pickup_month"]
    )

    assert {
        row["pickup_month"]: row["records"]
        for row in monthly
    } == config["expected_test_monthly"]

    assert all(
        row["records"] == row["unique_records"]
        for row in monthly
    )

    assert all(
        row["invalid_records"] == 0
        for row in monthly
    )

    assert {
        row["pickup_month"]: row["test_regions"]
        for row in monthly
    } == config["expected_test_regions_monthly"]


    # ==============================================
    # 7. Coverage and prediction method distribution
    # ==============================================

    methods = [
        row.asDict()
        for row in stored.groupBy(
            "pickup_month",
            "prediction_method"
        ).agg(

            F.count("*").alias("records"),

            F.countDistinct(
                "region_id"
            ).alias("regions")

        ).collect()
    ]

    methods.sort(
        key=lambda row: (
            row["pickup_month"],
            row["prediction_method"]
        )
    )

    assert sum(
        row["records"] for row in methods
    ) == config["expected_test_records"]

    assert sum(
        row["regions"] for row in methods
    ) == sum(
        row["test_regions"] for row in monthly
    )

    assert sum(
        row["regions"] for row in methods
        if row["prediction_method"] == "NO_TRAIN_DATA"
    ) == config["expected_test_only_regions"]

    report = {
        "status": "PASS",
        "source_run_id": config["source_run_id"],
        "configuration_sha256": config_sha256,
        "application_id": sc.applicationId,
        "monthly": monthly,
        "prediction_methods": methods,
        "records": sum(
            row["records"] for row in monthly
        ),
        "unique_records": sum(
            row["unique_records"] for row in monthly
        ),
        "retraining": False,
        "hyperparameter_changes": False,
        "accuracy_evaluation_performed": False,
        "execution_seconds": (
            time.perf_counter() - started
        )
    }

    with Path(report_path).open("x") as f:

        json.dump(
            report,
            f,
            indent=2,
            allow_nan=False
        )

    print("PAPER_PREDICTION=PASS", flush=True)

finally:

    spark.stop()
