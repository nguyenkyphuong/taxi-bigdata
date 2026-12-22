
"""Record-level paper-style random assignment.

The original Task 10 artifact remains immutable.
This module can be reused by training and evaluation.
"""

from pyspark.sql import functions as F


def assign_paper_split(df, seed=2026):

    payload = F.concat_ws(
        "|",
        F.lit(str(seed)),
        F.lit("paper_split"),
        F.col("pickup_month"),
        F.col("record_id")
    )

    hash_value = F.conv(
        F.substring(
            F.sha2(payload, 256),
            1,
            15
        ),
        16,
        10
    ).cast("long")

    # Exact integer comparison equivalent to u < 0.8.

    return df.withColumn(
        "paper_split",
        F.when(
            hash_value * F.lit(5)
            < F.lit(4 * 16**15),
            "train"
        ).otherwise("test")
    )


def count_if(condition):

    return F.sum(
        F.when(condition, 1).otherwise(0)
    )


def main():

    import sys
    import json
    import time

    from pathlib import Path
    from pyspark.sql import SparkSession

    (
        input_uri,
        accepted_uri,
        config_path,
        report_path
    ) = sys.argv[1:5]

    config = json.loads(
        Path(config_path).read_text()
    )

    started = time.perf_counter()

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:

        assert spark.sparkContext.master == "yarn"

        # ==========================================
        # 1. Assign new split to every accepted row
        # ==========================================

        source = (
            spark.read.parquet(input_uri)
            .select(
                "record_id",
                "pickup_month",
                "region_id",
                "label",
                "split"
            )
        )

        assigned = assign_paper_split(
            source,
            seed=config["seed"]
        )

        train = F.col("paper_split") == "train"
        test = F.col("paper_split") == "test"
        old_test = F.col("split") == "test"


        # ==========================================
        # 2. Aggregate regional support
        # ==========================================

        regions = (
            assigned.groupBy(
                "pickup_month",
                "region_id"
            )
            .agg(

                F.count("*").alias("records"),

                count_if(train).alias("train_records"),

                count_if(test).alias("test_records"),

                count_if(
                    old_test & train
                ).alias("old_test_to_new_train"),

                count_if(
                    old_test & test
                ).alias("old_test_to_new_test"),

                count_if(
                    ~old_test & test
                ).alias("old_train_to_new_test"),

                count_if(
                    F.col("record_id").isNull()
                    | F.col("pickup_month").isNull()
                    | F.col("region_id").isNull()
                    | F.col("label").isNull()
                    | ~F.col("label").isin(0, 1, 2)
                ).alias("invalid_rows"),

                *[
                    count_if(
                        train & (F.col("label") == i)
                    ).alias(f"train_class_{i}")

                    for i in range(3)
                ]
            )
        )

        n_classes = sum(
            (F.col(f"train_class_{i}") > 0)
            .cast("int")

            for i in range(3)
        )

        regions = regions.withColumn(
            "train_classes",
            n_classes
        )


        # ==========================================
        # 3. Monthly split and coverage summary
        # ==========================================

        tr = F.col("train_records")
        te = F.col("test_records")
        nc = F.col("train_classes")

        monthly = [
            row.asDict()
            for row in regions.groupBy("pickup_month")
            .agg(

                F.sum("records").alias("records"),

                F.sum("train_records").alias(
                    "train_records"
                ),

                F.sum("test_records").alias(
                    "test_records"
                ),

                F.sum("invalid_rows").alias(
                    "invalid_rows"
                ),

                F.count("*").alias(
                    "active_regions"
                ),

                count_if(tr > 0).alias(
                    "train_regions"
                ),

                count_if(te > 0).alias(
                    "test_regions"
                ),

                count_if(
                    (tr > 0) & (te > 0)
                ).alias("overlap_regions"),

                count_if(
                    (tr == 0) & (te > 0)
                ).alias("test_only_regions"),

                count_if(
                    (tr > 0) & (te == 0)
                ).alias("train_only_regions"),

                count_if(nc == 1).alias(
                    "single_class_train_regions"
                ),

                count_if(nc >= 2).alias(
                    "multiclass_train_regions"
                ),

                count_if(
                    (nc >= 2) & (tr < 10)
                ).alias("multiclass_below_10"),

                F.max("train_records").alias(
                    "largest_train_region"
                ),

                F.sum(
                    "old_test_to_new_train"
                ).alias("old_test_to_new_train"),

                F.sum(
                    "old_test_to_new_test"
                ).alias("old_test_to_new_test"),

                F.sum(
                    "old_train_to_new_test"
                ).alias("old_train_to_new_test")

            ).collect()
        ]

        monthly.sort(
            key=lambda row: row["pickup_month"]
        )

        assert len(monthly) == 6

        assert sum(
            row["records"] for row in monthly
        ) == config["expected_records"]

        assert all(
            row["invalid_rows"] == 0
            for row in monthly
        )

        assert all(
            row["records"] == (
                row["train_records"]
                + row["test_records"]
            )
            for row in monthly
        )

        assert all(
            row["active_regions"] == (
                row["overlap_regions"]
                + row["train_only_regions"]
                + row["test_only_regions"]
            )
            for row in monthly
        )


        # ==========================================
        # 4. Exact duplicate leakage audit
        # ==========================================

        duplicates = (
            spark.read.parquet(accepted_uri)
            .filter(F.col("exact_duplicate_count") > 1)
            .select(
                "record_id",
                "pickup_month",
                "duplicate_group_id"
            )
        )

        duplicate_assignment = assign_paper_split(
            duplicates,
            seed=config["seed"]
        )

        duplicate_groups = (
            duplicate_assignment.groupBy(
                "pickup_month",
                "duplicate_group_id"
            )
            .agg(

                F.count("*").alias("records"),

                count_if(
                    F.col("paper_split") == "train"
                ).alias("train_records"),

                count_if(
                    F.col("paper_split") == "test"
                ).alias("test_records")
            )
        )

        crossing = (
            (F.col("train_records") > 0)
            & (F.col("test_records") > 0)
        )

        duplicate_audit = duplicate_groups.agg(

            F.count("*").alias("duplicate_groups"),

            F.sum("records").alias(
                "records_in_duplicate_groups"
            ),

            count_if(crossing).alias(
                "cross_split_duplicate_groups"
            ),

            F.sum(
                F.when(
                    crossing,
                    F.col("test_records")
                ).otherwise(0)
            ).alias("test_records_with_train_duplicates")

        ).first().asDict()


        # ==========================================
        # 5. Save frozen split evidence
        # ==========================================

        report = {
            "status": "PASS",
            "application_id": (
                spark.sparkContext.applicationId
            ),
            "configuration": config,
            "monthly": monthly,
            "duplicate_audit": duplicate_audit,
            "old_artifact_modified": False,
            "new_physical_dataset_created": False,
            "model_training_performed": False,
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

        print(
            "PAPER_SPLIT_AUDIT=PASS",
            flush=True
        )

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
