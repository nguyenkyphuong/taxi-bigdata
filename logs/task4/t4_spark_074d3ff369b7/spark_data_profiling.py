
import csv
import json
import sys
import time
import hashlib
import re

from pathlib import Path
from collections import defaultdict
from functools import reduce

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark import StorageLevel


ROOT = Path(sys.argv[1])
HDFS_URI = sys.argv[2]
OUTPUT_PATH = Path(sys.argv[3])
PROTOCOL_SHA256 = sys.argv[4]

started = time.perf_counter()

spark = SparkSession.builder.getOrCreate()

spark.conf.set(
    "spark.sql.session.timeZone",
    "America/New_York"
)

# Không cho CSV column pruning thay đổi
# kết quả nhận diện corrupt records.
spark.conf.set(
    "spark.sql.csv.parser.columnPruning.enabled",
    "false"
)

assert spark.sparkContext.master == "yarn"

assert spark.conf.get(
    "spark.sql.shuffle.partitions"
) == "101"

print("SPARK_MASTER =", spark.sparkContext.master)
print("APPLICATION_ID =", spark.sparkContext.applicationId)
print("SHUFFLE_PARTITIONS =", spark.conf.get(
    "spark.sql.shuffle.partitions"
))
print("TIMEZONE =", spark.conf.get(
    "spark.sql.session.timeZone"
))

manifest_path = ROOT / "data_manifest.csv"

manifest_sha256 = hashlib.sha256(
    manifest_path.read_bytes()
).hexdigest()

with manifest_path.open(
    encoding="utf-8-sig", newline=""
) as f:
    manifest = list(csv.DictReader(f))

assert len(manifest) == 129

schema_groups = defaultdict(list)

for row in manifest:

    service = row["service"].strip().lower()
    columns = tuple(json.loads(row["columns"]))

    schema_groups[(service, columns)].append(row)

assert len(schema_groups) == 4

mapping = {
    "yellow": (
        "pickup_datetime",
        "pickup_latitude",
        "pickup_longitude"
    ),
    "green": (
        "lpep_pickup_datetime",
        "pickup_latitude",
        "pickup_longitude"
    ),
    "uber": (
        "Date/Time",
        "Lat",
        "Lon"
    )
}

START_DATE = "2014-04-01 00:00:00"
END_DATE = "2014-10-01 00:00:00"

# Bounding box sơ bộ, chỉ dùng để tạo diagnostic flag.
# Không phải ranh giới hành chính NYC.
LAT_MIN, LAT_MAX = 40.0, 41.5
LON_MIN, LON_MAX = -75.0, -73.0


def count_flag(column):
    return F.sum(
        F.when(column, 1).otherwise(0)
    ).cast("long")


def missing(column):
    return (
        column.isNull()
        | (F.length(F.trim(column)) == 0)
    )


def invalid_number(column, lower, upper):
    return (
        column.isNull()
        | F.isnan(column)
        | (column < lower)
        | (column > upper)
    )


frames = []

try:

    # ========================================================
    # 4. READ ALL FOUR SCHEMA VARIANTS
    # ========================================================

    for (service, columns), rows in sorted(
        schema_groups.items()
    ):

        paths = [
            HDFS_URI.rstrip("/") + row["hdfs_path"]
            for row in rows
        ]

        schema = T.StructType(
            [
                T.StructField(c, T.StringType(), True)
                for c in columns
            ]
            + [
                T.StructField(
                    "_corrupt_record",
                    T.StringType(),
                    True
                )
            ]
        )

        print(
            "READ_GROUP:",
            service,
            "files=", len(paths),
            "columns=", len(columns),
            flush=True
        )

        raw = (
            spark.read
            .option("header", "true")
            .option("enforceSchema", "false")
            .option("mode", "PERMISSIVE")
            .option(
                "columnNameOfCorruptRecord",
                "_corrupt_record"
            )
            .schema(schema)
            .csv(paths)
        )

        ts_name, lat_name, lon_name = mapping[service]

        # Canonical serialization:
        # sắp xếp tên trường, giữ null rõ ràng.
        # :id là metadata nguồn, không phải thuộc tính trip.
        content_columns = sorted(
            c for c in columns
            if c != ":id"
        )

        canonical_record = F.to_json(
            F.struct(
                *[
                    F.col(c).alias(c)
                    for c in content_columns
                ]
            ),
            options={"ignoreNullFields": "false"}
        )

        # Thống kê missing trên các trường nguồn.
        missing_fields = F.array(
            *[
                F.when(
                    missing(F.col(c)),
                    F.lit(c)
                )
                for c in columns
            ]
        )

        frame = raw.select(

            F.lit(service).alias("service"),

            F.regexp_replace(
                F.input_file_name(),
                r"^hdfs://[^/]+",
                ""
            ).alias("hdfs_path"),

            F.col(ts_name).alias("timestamp_raw"),

            F.col(lat_name).alias("latitude_raw"),

            F.col(lon_name).alias("longitude_raw"),

            F.col("_corrupt_record").isNotNull()
            .alias("malformed"),

            F.sha2(
                F.concat(
                    F.lit(service + "|"),
                    canonical_record
                ),
                256
            ).alias("duplicate_group_id"),

            F.filter(
                missing_fields,
                lambda x: x.isNotNull()
            ).alias("missing_fields")

        )

        frames.append(frame)

    df = reduce(
        lambda a, b: a.unionByName(b),
        frames
    )

    # ========================================================
    # 5. TIMESTAMP AND GPS DIAGNOSTICS
    # ========================================================

    timestamp_formats = [

        "yyyy-MM-dd HH:mm:ss",
        "yyyy-MM-dd'T'HH:mm:ss",
        "yyyy-MM-dd HH:mm:ss.SSS",
        "yyyy-MM-dd'T'HH:mm:ss.SSS"

    ]

    uber_formats = [

        "M/d/yyyy H:mm:ss",
        "M/d/yyyy HH:mm:ss"

    ]

    taxi_timestamp = F.coalesce(
        *[
            F.try_to_timestamp(
                F.trim(F.col("timestamp_raw")),
                F.lit(fmt)
            )
            for fmt in timestamp_formats
        ]
    )

    uber_timestamp = F.coalesce(
        *[
            F.try_to_timestamp(
                F.trim(F.col("timestamp_raw")),
                F.lit(fmt)
            )
            for fmt in uber_formats
        ]
    )

    df = (
        df
        .withColumn(
            "pickup_datetime",
            F.when(
                F.col("service") == "uber",
                uber_timestamp
            ).otherwise(taxi_timestamp)
        )
        .withColumn(
            "latitude",
            F.expr("try_cast(latitude_raw AS DOUBLE)")
        )
        .withColumn(
            "longitude",
            F.expr("try_cast(longitude_raw AS DOUBLE)")
        )
        .withColumn(
            "pickup_month",
            F.date_format(
                "pickup_datetime", "yyyy-MM"
            )
        )
    )

    df = (
        df
        .withColumn(
            "missing_timestamp",
            missing(F.col("timestamp_raw"))
        )
        .withColumn(
            "invalid_timestamp",
            F.col("pickup_datetime").isNull()
        )
        .withColumn(
            "out_of_scope_time",
            F.coalesce(
                (
                    F.col("pickup_datetime")
                    < F.lit(START_DATE).cast("timestamp")
                )
                |
                (
                    F.col("pickup_datetime")
                    >= F.lit(END_DATE).cast("timestamp")
                ),
                F.lit(False)
            )
        )
        .withColumn(
            "missing_latitude",
            missing(F.col("latitude_raw"))
        )
        .withColumn(
            "missing_longitude",
            missing(F.col("longitude_raw"))
        )
        .withColumn(
            "invalid_coordinate",
            invalid_number(
                F.col("latitude"), -90.0, 90.0
            )
            |
            invalid_number(
                F.col("longitude"), -180.0, 180.0
            )
        )
        .withColumn(
            "zero_coordinate",
            F.coalesce(
                (F.col("latitude") == 0)
                |
                (F.col("longitude") == 0),
                F.lit(False)
            )
        )
        .withColumn(
            "outside_diagnostic_bbox",
            (
                ~F.col("invalid_coordinate")
                & ~F.col("zero_coordinate")
                & (
                    ~F.col("latitude").between(
                        LAT_MIN, LAT_MAX
                    )
                    |
                    ~F.col("longitude").between(
                        LON_MIN, LON_MAX
                    )
                )
            )
        )
    )

    df = df.withColumn(
        "primary_quality_reason",

        F.when(
            F.col("malformed"),
            "MALFORMED_RECORD"
        )
        .when(
            F.col("invalid_timestamp"),
            "INVALID_TIMESTAMP"
        )
        .when(
            F.col("out_of_scope_time"),
            "OUT_OF_SCOPE_TIME"
        )
        .when(
            F.col("invalid_coordinate"),
            "INVALID_COORDINATE"
        )
        .when(
            F.col("zero_coordinate"),
            "ZERO_COORDINATE"
        )
        .otherwise("CORE_VALID")
    )

    # Lưu cache tạm trên disk để tái sử dụng
    # giữa các phép profiling, không ghi processed dataset.
    df.persist(StorageLevel.DISK_ONLY)

    # ========================================================
    # 6. FULL-SCALE FILE PROFILING
    # ========================================================

    profile_start = time.perf_counter()

    flags = [

        "malformed",
        "missing_timestamp",
        "invalid_timestamp",
        "out_of_scope_time",
        "missing_latitude",
        "missing_longitude",
        "invalid_coordinate",
        "zero_coordinate",
        "outside_diagnostic_bbox"

    ]

    profile = (

        df.groupBy("service", "hdfs_path")

        .agg(

            F.count("*").alias("row_count"),

            *[
                count_flag(F.col(c)).alias(c)
                for c in flags
            ],

            F.min("pickup_datetime")
            .cast("string")
            .alias("timestamp_min"),

            F.max("pickup_datetime")
            .cast("string")
            .alias("timestamp_max"),

            F.min("latitude").alias("latitude_min"),

            F.max("latitude").alias("latitude_max"),

            F.min("longitude").alias("longitude_min"),

            F.max("longitude").alias("longitude_max")

        )

        .orderBy("service", "hdfs_path")

        .collect()
    )

    file_profile = [
        row.asDict() for row in profile
    ]

    assert len(file_profile) == 129

    total_rows = sum(
        row["row_count"]
        for row in file_profile
    )

    file_profile_seconds = (
        time.perf_counter() - profile_start
    )

    print("FILES_PROFILED =", len(file_profile))
    print("TOTAL_ROWS =", total_rows)
    print("FILE_PROFILE_SECONDS =", file_profile_seconds)

    # ========================================================
    # 7. MONTHLY DISTRIBUTION AND QUALITY REASONS
    # ========================================================

    stage_start = time.perf_counter()

    monthly_profile = [

        row.asDict()
        for row in (

            df.groupBy(
                "service",
                "pickup_month"
            )

            .count()

            .orderBy(
                "service",
                "pickup_month"
            )

            .collect()
        )
    ]

    quality_reasons = [

        row.asDict()
        for row in (

            df.groupBy(
                "service",
                "primary_quality_reason"
            )

            .count()

            .orderBy(
                "service",
                "primary_quality_reason"
            )

            .collect()
        )
    ]

    missing_profile = [

        row.asDict()
        for row in (

            df.select(
                "service",
                F.explode("missing_fields")
                .alias("field")
            )

            .groupBy("service", "field")
            .count()
            .orderBy("service", "field")
            .collect()
        )
    ]

    quality_seconds = (
        time.perf_counter() - stage_start
    )

    # ========================================================
    # 8. FULL-SCALE DUPLICATE CANDIDATES
    # ========================================================

    duplicate_start = time.perf_counter()

    exact_groups = (

        df.filter(~F.col("malformed"))

        .groupBy(
            "service",
            "duplicate_group_id"
        )

        .count()

        .filter(F.col("count") > 1)
    )

    exact_duplicate_profile = [

        row.asDict()
        for row in (

            exact_groups.groupBy("service")

            .agg(

                F.count("*")
                .alias("duplicate_groups"),

                F.sum("count")
                .alias("rows_in_duplicate_groups"),

                F.sum(F.col("count") - 1)
                .alias("excess_duplicate_candidates"),

                F.max("count")
                .alias("maximum_multiplicity")

            )

            .collect()
        )
    ]

    near_groups = (

        df.filter(
            ~F.col("malformed")
            & ~F.col("invalid_timestamp")
            & ~F.col("invalid_coordinate")
            & ~F.col("zero_coordinate")
        )

        .groupBy(
            "service",
            "pickup_datetime",
            "latitude",
            "longitude"
        )

        .count()

        .filter(F.col("count") > 1)
    )

    near_duplicate_profile = [

        row.asDict()
        for row in (

            near_groups.groupBy("service")

            .agg(

                F.count("*")
                .alias("candidate_groups"),

                F.sum("count")
                .alias("rows_in_candidate_groups"),

                F.sum(F.col("count") - 1)
                .alias("excess_candidates")

            )

            .collect()
        )
    ]

    duplicate_seconds = (
        time.perf_counter() - duplicate_start
    )

    print(
        "DUPLICATE_PROFILE_SECONDS =",
        duplicate_seconds
    )

    # ========================================================
    # 9. RECONCILIATION
    # ========================================================

    expected = {
        row["hdfs_path"]: int(row["row_count"])
        for row in manifest
    }

    actual = {
        row["hdfs_path"]: row["row_count"]
        for row in file_profile
    }

    missing_files = sorted(
        set(expected) - set(actual)
    )

    unexpected_files = sorted(
        set(actual) - set(expected)
    )

    count_mismatches = [

        {
            "hdfs_path": path,
            "manifest_rows": expected[path],
            "spark_rows": actual[path],
            "difference": actual[path] - expected[path]
        }

        for path in sorted(
            set(expected) & set(actual)
        )

        if expected[path] != actual[path]

    ]

    expected_total = sum(expected.values())

    assert sum(
        row["count"] for row in quality_reasons
    ) == total_rows

    assert sum(
        row["count"] for row in monthly_profile
    ) == total_rows

    core_pairs = {

        (row["service"], row["pickup_month"])

        for row in monthly_profile

        if row["pickup_month"] in {
            f"2014-{m:02d}"
            for m in range(4, 10)
        }
    }

    elapsed = time.perf_counter() - started

    result = {

        "status": (
            "PASS"
            if not missing_files
            and not unexpected_files
            and not count_mismatches
            and len(core_pairs) == 18
            else "REVIEW_REQUIRED"
        ),

        "engine": "Spark",

        "master": spark.sparkContext.master,

        "spark_version": spark.version,

        "application_id":
            spark.sparkContext.applicationId,

        "protocol_sha256": PROTOCOL_SHA256,

        "manifest_sha256": manifest_sha256,

        "schema_variants": len(schema_groups),

        "files_profiled": len(file_profile),

        "total_rows": total_rows,

        "expected_rows": expected_total,

        "core_service_month_pairs": len(core_pairs),

        "shuffle_partitions":
            spark.conf.get(
                "spark.sql.shuffle.partitions"
            ),

        "timezone":
            spark.conf.get(
                "spark.sql.session.timeZone"
            ),

        "diagnostic_bbox": {
            "lat_min": LAT_MIN,
            "lat_max": LAT_MAX,
            "lon_min": LON_MIN,
            "lon_max": LON_MAX,
            "rejection_rule": False
        },

        "file_profile": file_profile,

        "monthly_profile": monthly_profile,

        "quality_reasons": quality_reasons,

        "missing_profile": missing_profile,

        "exact_duplicate_profile":
            exact_duplicate_profile,

        "near_duplicate_profile":
            near_duplicate_profile,

        "missing_files": missing_files,

        "unexpected_files": unexpected_files,

        "count_mismatches": count_mismatches,

        "timing_seconds": {

            "file_profile": file_profile_seconds,

            "quality_profile": quality_seconds,

            "duplicate_profile": duplicate_seconds,

            "application_before_output": elapsed

        },

        "raw_data_modified": False,

        "records_removed": 0

    }

    OUTPUT_PATH.write_text(
        json.dumps(
            result,
            indent=2,
            ensure_ascii=False,
            default=str
        ),
        encoding="utf-8"
    )

    print("PROFILE_STATUS =", result["status"])
    print("SPARK_PROFILING_FINISHED", flush=True)

finally:

    if "df" in locals():
        df.unpersist()

    spark.stop()
