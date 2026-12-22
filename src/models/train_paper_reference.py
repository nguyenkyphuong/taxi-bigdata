
"""Full-data paper-style adapted regional LR training."""

import sys
import os
import json
import time
import hashlib

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


(
    input_uri,
    split_source,
    core_source,
    config_path,
    config_sha256,
    month,
    expected_json,
    output_uri,
    report_path
) = sys.argv[1:10]


def sha256(path):

    return hashlib.sha256(
        Path(path).read_bytes()
    ).hexdigest()


assert sha256(config_path) == config_sha256

config = json.loads(
    Path(config_path).read_text()
)

expected = json.loads(expected_json)

assert sha256(core_source) == config["core_sha256"]

assert sha256(split_source) == (
    config["split_source_sha256"]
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
    pickup_month string,
    region_id string,
    train_records long,
    class_counts array<long>,
    n_classes int,
    majority_label int,
    training_method string,
    fit_status string,
    model_json string,
    optimizer_status int,
    optimizer_iterations int,
    failure_reason string,
    fit_seconds double
"""


def train_region(pdf):

    import os

    # Limit numerical library threading before importing
    # the local optimizer in each Spark worker.

    for variable in [
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "MKL_NUM_THREADS",
        "NUMEXPR_NUM_THREADS"
    ]:

        os.environ[variable] = "1"

    import numpy as np
    import pandas as pd

    from pyspark import SparkFiles

    from paper_lr_core import fit_paper_lr

    worker_core = SparkFiles.get("paper_lr_core.py")

    assert sha256(worker_core) == config["core_sha256"]

    assert (pdf["paper_split"] == "train").all()

    pdf = pdf.sort_values(
        "record_id",
        kind="mergesort"
    )

    X = pdf[
        ["pickup_latitude", "pickup_longitude"]
    ].to_numpy(dtype=np.float64)

    y = pdf["label"].to_numpy(dtype=np.int64)

    assert np.isfinite(X).all()
    assert np.isin(y, [0, 1, 2]).all()

    counts = np.bincount(
        y,
        minlength=3
    )

    n_classes = int(
        np.count_nonzero(counts)
    )

    winners = np.flatnonzero(
        counts == counts.max()
    )

    majority = (
        int(winners[0])
        if len(winners) == 1
        else -2
    )

    row = {
        "pickup_month": str(pdf["pickup_month"].iloc[0]),
        "region_id": str(pdf["region_id"].iloc[0]),
        "train_records": int(len(pdf)),
        "class_counts": counts.tolist(),
        "n_classes": n_classes,
        "majority_label": majority,
        "training_method": None,
        "fit_status": None,
        "model_json": None,
        "optimizer_status": None,
        "optimizer_iterations": None,
        "failure_reason": None,
        "fit_seconds": 0.0
    }

    # Single-class regions cannot learn a meaningful
    # multiclass decision boundary.

    if n_classes == 1:

        row.update({
            "training_method": "SINGLE_CLASS",
            "fit_status": "NOT_REQUIRED"
        })

        return pd.DataFrame([row])

    fit_started = time.perf_counter()

    try:

        # All multiclass regions are attempted.
        # No minimum-support threshold.

        model = fit_paper_lr(
            X,
            y,
            intercept=False
        )

        row["optimizer_status"] = (
            model["optimizer_status"]
        )

        row["optimizer_iterations"] = (
            model["iterations"]
        )

        iteration_limit = (
            model["finite"]
            and model["optimizer_status"] == 1
            and model["iterations"] >= config["max_iter"]
        )

        if model["finite"] and model["optimizer_success"]:

            row.update({
                "training_method": "LR",
                "fit_status": "SUCCESS",
                "model_json": json.dumps(
                    model,
                    allow_nan=False
                )
            })

        elif iteration_limit:

            row.update({
                "training_method": "LR_ITERATION_LIMIT",
                "fit_status": "FINITE_ITERATION_LIMIT",
                "model_json": json.dumps(
                    model,
                    allow_nan=False
                ),
                "failure_reason": model["optimizer_message"]
            })

        else:

            row.update({
                "training_method": "FIT_FAILURE",
                "fit_status": "FAILED",
                "failure_reason": model["optimizer_message"]
            })

    except Exception as exc:

        row.update({
            "training_method": "FIT_FAILURE",
            "fit_status": "FAILED",
            "failure_reason": str(exc)[:1000]
        })

    row["fit_seconds"] = (
        time.perf_counter() - fit_started
    )

    return pd.DataFrame([row])


try:

    # ==============================================
    # 3. Reconstruct frozen record-level assignment
    # ==============================================

    source = (
        spark.read
        .option("basePath", input_uri)
        .parquet(
            input_uri + "/pickup_month=" + month
        )
        .select(
            *KEYS,
            "record_id",
            "pickup_latitude",
            "pickup_longitude",
            "label"
        )
    )

    train = (
        assign_paper_split(
            source,
            seed=config["split_seed"]
        )
        .filter(F.col("paper_split") == "train")
    )

    # Only rows assigned to the new train split
    # enter the regional fitting function.

    models = (
        train.groupBy(*KEYS)
        .applyInPandas(
            train_region,
            schema=SCHEMA
        )
    )

    # Write once before running any aggregate actions.
    # This avoids executing model training twice.

    models.write.mode(
        "errorifexists"
    ).parquet(output_uri)

    stored = spark.read.parquet(output_uri)


    # ==============================================
    # 4. Validate persisted model population
    # ==============================================

    methods = [
        row.asDict()
        for row in stored.groupBy(
            "training_method"
        ).agg(

            F.count("*").alias("regions"),

            F.sum("train_records").alias(
                "train_records"
            ),

            F.sum("fit_seconds").alias(
                "fit_seconds"
            )

        ).collect()
    ]

    metrics = stored.agg(

        F.count("*").alias("output_regions"),

        F.countDistinct(
            *KEYS
        ).alias("unique_regions"),

        F.sum("train_records").alias(
            "train_records"
        ),

        F.sum(
            (F.col("n_classes") >= 2)
            .cast("long")
        ).alias("multiclass_regions"),

        F.sum(
            (F.col("n_classes") == 1)
            .cast("long")
        ).alias("single_class_regions"),

        F.sum(
            (
                F.col("training_method").isin(
                    "LR",
                    "LR_ITERATION_LIMIT"
                )
                & F.col("model_json").isNull()
            ).cast("long")
        ).alias("missing_models"),

        F.sum(
            (F.col("pickup_month") != month)
            .cast("long")
        ).alias("wrong_month_regions"),

        F.max("fit_seconds").alias(
            "max_fit_seconds"
        )

    ).first().asDict()

    assert metrics["train_records"] == (
        expected["train_records"]
    )

    assert metrics["output_regions"] == (
        expected["train_regions"]
    )

    assert metrics["unique_regions"] == (
        expected["train_regions"]
    )

    assert metrics["multiclass_regions"] == (
        expected["multiclass_train_regions"]
    )

    assert metrics["single_class_regions"] == (
        expected["single_class_train_regions"]
    )

    assert metrics["missing_models"] == 0
    assert metrics["wrong_month_regions"] == 0

    method_counts = {
        row["training_method"]: row["regions"]
        for row in methods
    }

    assert (
        method_counts.get("LR", 0)
        + method_counts.get("LR_ITERATION_LIMIT", 0)
        + method_counts.get("FIT_FAILURE", 0)
        == expected["multiclass_train_regions"]
    )

    report = {
        "status": "PASS",
        "pickup_month": month,
        "application_id": sc.applicationId,
        "configuration_sha256": config_sha256,
        "metrics": metrics,
        "training_methods": methods,
        "test_access_for_fitting": False,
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

    print("PAPER_MONTH_TRAINING=PASS", flush=True)

finally:

    spark.stop()
