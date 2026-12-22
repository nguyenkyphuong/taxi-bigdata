
"""Task 11 — Official prediction using frozen regional LR models."""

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
    core_path,
    core_sha256,
    expected_json,
    output_uri,
    report_path
) = sys.argv[1:8]

started = time.perf_counter()

model_uris = json.loads(model_uris_json)
expected = json.loads(expected_json)

KEYS = ["pickup_month", "region_id"]

FEATURES = [
    "pickup_latitude",
    "pickup_longitude"
]

OUTPUT_COLUMNS = [
    "record_id",
    "pickup_month",
    "region_id",
    "label",
    "prediction",
    "regional_majority_prediction",
    "prediction_method"
]

SCHEMA = """
    record_id string,
    pickup_month string,
    region_id string,
    label int,
    prediction int,
    regional_majority_prediction int,
    prediction_method string
"""

assert hashlib.sha256(
    Path(core_path).read_bytes()
).hexdigest() == core_sha256

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# 1. Apply the frozen model to each month-region

def predict_region(test_pdf, model_pdf):

    import numpy as np
    import pandas as pd
    from threadpoolctl import threadpool_limits

    import regional_lr_core as lr

    assert hashlib.sha256(
        Path(lr.__file__).read_bytes()
    ).hexdigest() == core_sha256

    assert len(model_pdf) <= 1

    n = len(test_pdf)

    if n == 0:

        return pd.DataFrame(
            columns=OUTPUT_COLUMNS
        )

    X = test_pdf[FEATURES].to_numpy(
        dtype=np.float64
    )

    assert np.isfinite(X).all()

    if model_pdf.empty:

        method = "NO_TRAIN_DATA"
        majority = lr.UNKNOWN

        predictions = np.full(
            n, lr.UNKNOWN, dtype=np.int32
        )

    else:

        row = model_pdf.iloc[0]

        method = str(row["training_method"])
        majority = int(row["majority_label"])

        if method == "LR":

            assert row["fit_status"] == "SUCCESS"

            model = json.loads(row["model_json"])

            assert model["status"] == "SUCCESS"
            assert model["implementation_version"] == (
                lr.IMPLEMENTATION_VERSION
            )

            with threadpool_limits(limits=1):

                predictions = lr.predict_global(
                    X, model
                )

        elif method in {
            "SINGLE_CLASS",
            "BELOW_SUPPORT",
            "INSUFFICIENT_CLASS_SUPPORT",
            "FIT_FAILURE"
        }:

            predictions = np.full(
                n, majority, dtype=np.int32
            )

        else:

            raise ValueError(
                f"Unexpected prediction method: {method}"
            )

    assert len(predictions) == n

    assert np.isin(
        predictions, [-2, -1, 0, 1, 2]
    ).all()

    result = test_pdf[
        ["record_id", *KEYS, "label"]
    ].copy()

    result["prediction"] = predictions

    result["regional_majority_prediction"] = (
        np.full(n, majority, dtype=np.int32)
    )

    result["prediction_method"] = method

    return result[OUTPUT_COLUMNS]


try:

    assert spark.sparkContext.master == "yarn"

    spark.sparkContext.addPyFile(core_path)

    # 2. Read only the official test partitions

    test = (
        spark.read
        .option("basePath", input_uri)
        .parquet(
            input_uri + "/pickup_month=*/split=test"
        )
        .select(
            "record_id",
            *KEYS,
            *FEATURES,
            "label"
        )
    )

    # 3. Load the six frozen monthly model artifacts

    models = (
        spark.read.parquet(*model_uris)
        .select(
            *KEYS,
            "training_method",
            "fit_status",
            "majority_label",
            "model_json"
        )
    )

    # 4. Distributed prediction
    #
    # Co-group avoids copying the serialized model
    # into every individual test record.

    prediction_started = time.perf_counter()

    predictions = (
        test.groupBy(*KEYS)
        .cogroup(models.groupBy(*KEYS))
        .applyInPandas(
            predict_region,
            schema=SCHEMA
        )
    )

    predictions.write.mode(
        "errorifexists"
    ).partitionBy(
        "pickup_month"
    ).parquet(
        output_uri,
        compression="snappy"
    )

    prediction_seconds = (
        time.perf_counter() - prediction_started
    )

    # 5. Validate saved predictions

    saved = spark.read.parquet(output_uri)

    monthly = [
        row.asDict()
        for row in saved.groupBy("pickup_month").agg(

            F.count("*").alias("records"),

            F.countDistinct("record_id").alias(
                "unique_records"
            ),

            F.sum(
                (F.col("prediction") == -1)
                .cast("long")
            ).alias("unknown_predictions"),

            F.sum(
                (F.col("prediction") == -2)
                .cast("long")
            ).alias("tie_predictions"),

            F.sum(
                (F.col("prediction_method") == "LR")
                .cast("long")
            ).alias("lr_predictions"),

            F.sum(
                (
                    F.col("prediction").isNull()
                    | ~F.col("prediction").isin(
                        -2, -1, 0, 1, 2
                    )
                    | F.col("label").isNull()
                    | ~F.col("label").isin(0, 1, 2)
                ).cast("long")
            ).alias("invalid_records")

        ).collect()
    ]

    monthly.sort(
        key=lambda row: row["pickup_month"]
    )

    assert {
        row["pickup_month"]: row["records"]
        for row in monthly
    } == expected

    assert all(
        row["records"] == row["unique_records"]
        for row in monthly
    )

    assert sum(
        row["invalid_records"] for row in monthly
    ) == 0

    total_unique = saved.agg(
        F.countDistinct("record_id")
        .alias("unique_records")
    ).first()["unique_records"]

    assert total_unique == sum(expected.values())

    methods = [
        row.asDict()
        for row in saved.groupBy(
            "prediction_method"
        ).count().collect()
    ]

    report = {
        "status": "PASS",
        "application_id": spark.sparkContext.applicationId,
        "test_records": sum(expected.values()),
        "unique_records": total_unique,
        "monthly": monthly,
        "prediction_methods": methods,
        "prediction_seconds": prediction_seconds,
        "total_elapsed_seconds": (
            time.perf_counter() - started
        ),
        "core_sha256": core_sha256,
        "model_uris": model_uris,
        "output_uri": output_uri,
        "retraining": False,
        "hyperparameter_changes": False,
        "evaluation_performed": False
    }

    with Path(report_path).open(
        "x", encoding="utf-8"
    ) as f:

        json.dump(
            report, f, indent=2, allow_nan=False
        )

    print(
        "TASK11_PREDICTION_RESULT="
        + json.dumps(report),
        flush=True
    )

finally:

    spark.stop()
