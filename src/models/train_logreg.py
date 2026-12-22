
"""Task 11 — Official adapted regional logistic regression."""

import os
import sys
import json
import time
import hashlib

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


(
    input_uri,
    core_path,
    config_path,
    config_sha256,
    month,
    expected_json,
    output_uri,
    report_path
) = sys.argv[1:9]

started = time.perf_counter()

assert hashlib.sha256(
    Path(config_path).read_bytes()
).hexdigest() == config_sha256

config = json.loads(Path(config_path).read_text())
expected = json.loads(expected_json)

assert config["status"] == "LOCKED_FOR_BASELINE"
assert config["training"]["population"] == "FULL_TRAIN"
assert config["training"]["split"] == "train"
assert month == expected["pickup_month"]

KEYS = config["routing_columns"]
FEATURES = config["features"]
ELIGIBILITY = config["eligibility"]
REG = config["hyperparameters"]["regParam"]
CORE_SHA256 = config["implementation"]["sha256"]

assert hashlib.sha256(
    Path(core_path).read_bytes()
).hexdigest() == CORE_SHA256

spark = SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

execution_started = time.perf_counter()


# 1. Regional training function

def train_region(pdf):

    import numpy as np
    import pandas as pd

    import regional_lr_core as lr

    assert hashlib.sha256(
        Path(lr.__file__).read_bytes()
    ).hexdigest() == CORE_SHA256

    assert lr.IMPLEMENTATION_VERSION == (
        config["implementation"]["version"]
    )

    pdf = pdf.sort_values(
        "record_id", kind="mergesort"
    )

    assert set(pdf["train_subset"]).issubset(
        config["training"]["subsets"]
    )

    X = pdf[FEATURES].to_numpy(dtype=np.float64)
    y = pdf["label"].to_numpy(dtype=np.int32)

    assert np.isfinite(X).all()
    assert np.isin(y, list(config["label_mapping"].values())).all()

    n = len(y)
    classes, counts = np.unique(y, return_counts=True)

    majority = lr.majority_fallback(y)

    model_json = None
    fit_status = "NOT_APPLICABLE"
    failure_reason = None
    fit_seconds = 0.0

    if len(classes) == 1:
        method = "SINGLE_CLASS"

    elif n < ELIGIBILITY["minimum_support"]:
        method = "BELOW_SUPPORT"

    elif counts.min() < ELIGIBILITY[
        "minimum_records_per_observed_class"
    ]:
        method = "INSUFFICIENT_CLASS_SUPPORT"

    else:

        method = "FIT_FAILURE"
        fit_started = time.perf_counter()

        try:
            model = lr.fit_regional_lr(X, y, reg=REG)

        except Exception as error:

            fit_status = "FIT_EXCEPTION"
            failure_reason = repr(error)

        else:

            fit_status = model["status"]

            if fit_status == "SUCCESS":

                model_json = json.dumps(
                    model, allow_nan=False
                )

                restored = json.loads(model_json)

                assert restored["classes"] == classes.tolist()

                # Check serialization using training data only.
                X_check = X[:8]

                p1 = lr.predict_proba(X_check, model)
                p2 = lr.predict_proba(X_check, restored)

                assert np.isfinite(p1).all()

                assert np.allclose(
                    p1.sum(axis=1), 1.0,
                    atol=1e-12, rtol=0
                )

                assert np.array_equal(p1, p2)

                method = "LR"

            else:

                failure_reason = str(
                    model.get("solver_message", fit_status)
                )

        fit_seconds = (
            time.perf_counter() - fit_started
        )

    return pd.DataFrame([{
        "pickup_month": str(pdf["pickup_month"].iloc[0]),
        "region_id": str(pdf["region_id"].iloc[0]),
        "train_records": n,
        "class_counts": np.bincount(
            y, minlength=3
        ).tolist(),
        "n_classes": len(classes),
        "majority_label": int(majority),
        "training_method": method,
        "fit_status": fit_status,
        "failure_reason": failure_reason,
        "model_json": model_json,
        "fit_seconds": fit_seconds,
        "executor_container": os.environ.get(
            "CONTAINER_ID", "UNKNOWN"
        ),
        "python_worker_pid": os.getpid()
    }])


SCHEMA = """
    pickup_month string,
    region_id string,
    train_records long,
    class_counts array<long>,
    n_classes int,
    majority_label int,
    training_method string,
    fit_status string,
    failure_reason string,
    model_json string,
    fit_seconds double,
    executor_container string,
    python_worker_pid long
"""


try:

    assert spark.sparkContext.master == "yarn"

    spark.sparkContext.addPyFile(core_path)

    # 2. Read only the physical training partition

    train = (
        spark.read
        .option("basePath", input_uri)
        .parquet(
            input_uri
            + f"/pickup_month={month}/split=train"
        )
        .select(
            *KEYS,
            *FEATURES,
            "record_id",
            "label",
            "train_subset"
        )
    )

    partitions = int(
        spark.conf.get("spark.sql.shuffle.partitions")
    )

    # 3. Distributed regional LR training

    models = (
        train.repartition(partitions, *KEYS)
        .groupBy(*KEYS)
        .applyInPandas(
            train_region,
            schema=SCHEMA
        )
    )

    # Materialize once: avoid repeated model fitting.

    models.write.mode("errorifexists").parquet(
        output_uri,
        compression="snappy"
    )

    # 4. Validate the persisted output

    saved = spark.read.parquet(output_uri)

    summary = saved.agg(
        F.count("*").alias("output_regions"),

        F.countDistinct("region_id").alias(
            "unique_regions"
        ),

        F.sum("train_records").alias("train_records"),

        F.sum(
            F.col("training_method")
            .isin("LR", "FIT_FAILURE")
            .cast("long")
        ).alias("eligible_models"),

        F.sum(
            (F.col("training_method") == "LR")
            .cast("long")
        ).alias("successful_models"),

        F.sum(
            (F.col("training_method") == "FIT_FAILURE")
            .cast("long")
        ).alias("fit_failures"),

        F.sum(
            F.when(
                F.col("training_method") == "FIT_FAILURE",
                F.col("train_records")
            ).otherwise(0)
        ).alias("failed_model_records"),

        F.sum(
            (
                (F.col("training_method") == "LR")
                & F.col("model_json").isNull()
            ).cast("long")
        ).alias("missing_models"),

        F.sum(
            (F.col("pickup_month") != month)
            .cast("long")
        ).alias("wrong_month_regions"),

        F.sum("fit_seconds").alias("serial_fit_seconds"),

        F.max("fit_seconds").alias("max_fit_seconds")

    ).first().asDict()

    assert summary["output_regions"] == expected["train_regions"]

    assert summary["unique_regions"] == summary["output_regions"]

    assert summary["train_records"] == expected["train_records"]

    assert summary["eligible_models"] == expected["eligible_models"]

    assert (
        summary["successful_models"]
        + summary["fit_failures"]
        == summary["eligible_models"]
    )

    assert summary["missing_models"] == 0
    assert summary["wrong_month_regions"] == 0

    methods = [
        row.asDict()
        for row in saved.groupBy("training_method").agg(
            F.count("*").alias("regions"),
            F.sum("train_records").alias("train_records")
        ).collect()
    ]

    workers = [
        row.asDict()
        for row in saved.groupBy(
            "executor_container",
            "python_worker_pid"
        ).agg(
            F.count("*").alias("regions")
        ).collect()
    ]

    report = {
        "status": (
            "PASS"
            if summary["fit_failures"] == 0
            else "REVIEW_REQUIRED"
        ),
        "pickup_month": month,
        "training_population": "FULL_TRAIN",
        "configuration_sha256": config_sha256,
        "core_sha256": CORE_SHA256,
        "application_id": spark.sparkContext.applicationId,
        "metrics": summary,
        "training_methods": methods,
        "workers": workers,
        "execution_seconds": (
            time.perf_counter() - execution_started
        ),
        "total_elapsed_seconds": (
            time.perf_counter() - started
        ),
        "output_uri": output_uri,
        "test_access": False
    }

    with Path(report_path).open("x", encoding="utf-8") as f:
        json.dump(report, f, indent=2, allow_nan=False)

    print(
        "TASK11_MONTH_RESULT="
        + json.dumps(report),
        flush=True
    )

finally:
    spark.stop()
