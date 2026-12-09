
import csv
import io
import os
import sys
import json
import hashlib
import subprocess
import tempfile

from pathlib import Path
from functools import reduce, partial
from collections import defaultdict

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark import StorageLevel


# ============================================================
# 1. RESEARCH CONSTANTS
# ============================================================

TIMEZONE = "America/New_York"

START_DATE = "2014-04-01 00:00:00"
END_DATE = "2014-10-01 00:00:00"

MAPPING = {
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

LABEL_MAPPING = {
    "yellow": 0,
    "green": 1,
    "uber": 2
}

TAXI_FORMATS = [
    "yyyy-MM-dd HH:mm:ss",
    "yyyy-MM-dd'T'HH:mm:ss",
    "yyyy-MM-dd HH:mm:ss.SSS",
    "yyyy-MM-dd'T'HH:mm:ss.SSS"
]

UBER_FORMATS = [
    "M/d/yyyy H:mm:ss",
    "M/d/yyyy HH:mm:ss"
]

QUALITY_REASONS = [
    "MALFORMED_RECORD",
    "UNKNOWN_SERVICE",
    "INVALID_TIMESTAMP",
    "OUT_OF_SCOPE_TIME",
    "INVALID_COORDINATE",
    "ZERO_COORDINATE",
    "CORE_VALID"
]

HADOOP_HOME = "/opt/hadoop-3.4.1"

INPUT_SCHEMA = T.StructType([
    T.StructField("source_file", T.StringType(), False),
    T.StructField("source_record_ordinal", T.LongType(), False),
    T.StructField("raw_csv", T.StringType(), False),
    T.StructField("token_count", T.IntegerType(), False),
    T.StructField("record_id", T.StringType(), False)
])


# ============================================================
# 2. STABLE RECORD ID
# ============================================================

def make_record_id(source_file, ordinal):

    payload = json.dumps(
        [source_file, ordinal],
        ensure_ascii=False,
        separators=(",", ":")
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()


# ============================================================
# 3. DISTRIBUTED LOGICAL CSV READER
# ============================================================

class TrackingLines:

    def __init__(self, stream):
        self.stream = iter(stream)
        self.buffer = []

    def __iter__(self):
        return self

    def __next__(self):
        line = next(self.stream)
        self.buffer.append(line)
        return line

    def take_record(self):

        record = "".join(self.buffer)
        self.buffer.clear()

        if record.endswith("\r\n"):
            return record[:-2]

        if record.endswith(("\n", "\r")):
            return record[:-1]

        return record


def read_partition(entries, hdfs_uri):

    env = {
        **os.environ,
        "JAVA_HOME":
            "/usr/lib/jvm/java-11-openjdk-amd64",
        "HADOOP_HOME": HADOOP_HOME,
        "HADOOP_CONF_DIR":
            "/content/taxi_distributed_runtime/master/conf"
    }

    for entry in entries:

        source_file = entry["relative_path"]
        hdfs_path = entry["hdfs_path"]
        expected_columns = json.loads(entry["columns"])

        with tempfile.TemporaryFile() as error_log:

            proc = subprocess.Popen(
                [
                    HADOOP_HOME + "/bin/hdfs",
                    "dfs",
                    "-fs", hdfs_uri,
                    "-cat", hdfs_path
                ],
                stdout=subprocess.PIPE,
                stderr=error_log,
                env=env
            )

            ordinal = 0

            try:
                with io.TextIOWrapper(
                    proc.stdout,
                    encoding="utf-8-sig",
                    newline=""
                ) as stream:

                    lines = TrackingLines(stream)

                    reader = csv.reader(
                        lines,
                        strict=True,
                        doublequote=True,
                        escapechar="\\"
                    )

                    header = next(reader, None)
                    lines.take_record()

                    if header != expected_columns:
                        raise RuntimeError(
                            f"HEADER_MISMATCH: {source_file}"
                        )

                    try:
                        for fields in reader:

                            raw_record = lines.take_record()

                            # Physical blank lines do not
                            # constitute CSV data records.
                            if not fields and raw_record == "":
                                continue

                            ordinal += 1

                            yield (
                                source_file,
                                ordinal,
                                raw_record,
                                len(fields),
                                make_record_id(
                                    source_file, ordinal
                                )
                            )

                    except csv.Error as exc:
                        raise RuntimeError(
                            "CSV_RECORD_BOUNDARY_ERROR: "
                            f"{source_file}; "
                            f"next_ordinal={ordinal + 1}; "
                            f"physical_line={reader.line_num}"
                        ) from exc

                if proc.wait() != 0:

                    error_log.seek(0)

                    raise RuntimeError(
                        error_log.read().decode(
                            "utf-8",
                            errors="replace"
                        )
                    )

            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()


# ============================================================
# 4. SCHEMA-AWARE PARSING & UNION
# ============================================================

def read_normalized_sources(
    spark,
    manifest,
    hdfs_uri
):

    schema_groups = defaultdict(list)

    for entry in manifest:

        service = entry["service"].strip().lower()

        columns = tuple(
            json.loads(entry["columns"])
        )

        if service not in MAPPING:
            raise RuntimeError(
                f"UNKNOWN_MANIFEST_SERVICE: {service}"
            )

        schema_groups[
            (service, columns)
        ].append(entry)

    frames = []

    for (service, columns), entries in sorted(
        schema_groups.items()
    ):

        print(
            "READ_GROUP:",
            service,
            "files=", len(entries),
            "columns=", len(columns),
            flush=True
        )

        rdd = (
            spark.sparkContext
            .parallelize(entries, len(entries))
            .mapPartitions(
                partial(
                    read_partition,
                    hdfs_uri=hdfs_uri
                )
            )
        )

        raw = spark.createDataFrame(
            rdd,
            INPUT_SCHEMA
        )

        ddl = ", ".join(
            f"`{c.replace('`', '``')}` STRING"
            for c in columns
        ) + ", `_corrupt_record` STRING"

        parsed = (
            raw.withColumn(
                "parsed",
                F.from_csv(
                    F.col("raw_csv"),
                    ddl,
                    {
                        "mode": "PERMISSIVE",
                        "columnNameOfCorruptRecord":
                            "_corrupt_record"
                    }
                )
            )
            .select("*", "parsed.*")
            .drop("parsed")
        )

        content_columns = sorted(
            c for c in columns
            if c != ":id"
        )

        canonical_record = F.to_json(
            F.struct(*[
                F.col(c).alias(c)
                for c in content_columns
            ]),
            options={
                "ignoreNullFields": "false"
            }
        )

        malformed = (
            F.col("_corrupt_record").isNotNull()
            | (F.col("token_count") != len(columns))
        )

        ts_col, lat_col, lon_col = MAPPING[service]

        frame = parsed.select(

            "record_id",
            "source_file",
            "source_record_ordinal",
            "raw_csv",
            "token_count",

            F.lit(service)
            .alias("service_type"),

            F.col(ts_col)
            .alias("pickup_datetime_raw"),

            F.col(lat_col)
            .alias("pickup_latitude_raw"),

            F.col(lon_col)
            .alias("pickup_longitude_raw"),

            malformed.alias("malformed"),

            F.when(
                ~malformed,
                F.sha2(
                    F.concat(
                        F.lit(service + "|"),
                        canonical_record
                    ),
                    256
                )
            ).alias("duplicate_group_id")
        )

        frames.append(frame)

    if not frames:
        raise RuntimeError("No input frames")

    return reduce(
        lambda a, b: a.unionByName(b),
        frames
    )


# ============================================================
# 5. TIMESTAMP, GPS & LABEL NORMALIZATION
# ============================================================

def normalize_values(df):

    taxi_timestamp = F.coalesce(*[
        F.try_to_timestamp(
            F.trim("pickup_datetime_raw"),
            F.lit(fmt)
        )
        for fmt in TAXI_FORMATS
    ])

    uber_timestamp = F.coalesce(*[
        F.try_to_timestamp(
            F.trim("pickup_datetime_raw"),
            F.lit(fmt)
        )
        for fmt in UBER_FORMATS
    ])

    return (
        df.withColumn(
            "pickup_datetime",
            F.when(
                F.col("service_type") == "uber",
                uber_timestamp
            ).otherwise(taxi_timestamp)
        )
        .withColumn(
            "pickup_latitude",
            F.expr(
                "try_cast(pickup_latitude_raw AS DOUBLE)"
            )
        )
        .withColumn(
            "pickup_longitude",
            F.expr(
                "try_cast(pickup_longitude_raw AS DOUBLE)"
            )
        )
        .withColumn(
            "pickup_month",
            F.date_format(
                "pickup_datetime", "yyyy-MM"
            )
        )
        .withColumn(
            "label",
            F.when(
                F.col("service_type") == "yellow", 0
            ).when(
                F.col("service_type") == "green", 1
            ).when(
                F.col("service_type") == "uber", 2
            ).otherwise(
                F.lit(None).cast("int")
            )
        )
    )


# ============================================================
# 6. QUALITY VALIDATION
# ============================================================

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


def apply_quality_rules(df):

    ts = F.col("pickup_datetime")
    lat = F.col("pickup_latitude")
    lon = F.col("pickup_longitude")

    df = (
        df.withColumn(
            "unknown_service",
            F.coalesce(
                ~F.col("service_type").isin(
                    "yellow", "green", "uber"
                ),
                F.lit(True)
            )
        )
        .withColumn(
            "missing_timestamp",
            missing(F.col("pickup_datetime_raw"))
        )
        .withColumn(
            "invalid_timestamp",
            ts.isNull()
        )
        .withColumn(
            "out_of_scope_time",
            F.coalesce(
                (ts < F.lit(START_DATE).cast("timestamp"))
                | (ts >= F.lit(END_DATE).cast("timestamp")),
                F.lit(False)
            )
        )
        .withColumn(
            "missing_latitude",
            missing(F.col("pickup_latitude_raw"))
        )
        .withColumn(
            "missing_longitude",
            missing(F.col("pickup_longitude_raw"))
        )
        .withColumn(
            "invalid_coordinate",
            invalid_number(lat, -90.0, 90.0)
            | invalid_number(lon, -180.0, 180.0)
        )
        .withColumn(
            "zero_coordinate",
            F.coalesce(
                (lat == 0) | (lon == 0),
                F.lit(False)
            )
        )
        .withColumn(
            "outside_diagnostic_bbox",
            ~F.col("invalid_coordinate")
            & ~F.col("zero_coordinate")
            & (
                ~lat.between(40.0, 41.5)
                | ~lon.between(-75.0, -73.0)
            )
        )
    )

    reason = (
        F.when(
            F.col("malformed"),
            "MALFORMED_RECORD"
        )
        .when(
            F.col("unknown_service"),
            "UNKNOWN_SERVICE"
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

    return (
        df.withColumn(
            "primary_quality_reason",
            reason
        )
        .withColumn(
            "rejected_raw_csv",
            F.when(
                F.col("primary_quality_reason")
                != "CORE_VALID",
                F.col("raw_csv")
            )
        )
        .drop("raw_csv")
    )


# ============================================================
# 7. DUPLICATE IDENTIFICATION
# ============================================================

EXACT_KEYS = [
    "service_type",
    "duplicate_group_id"
]

NEAR_KEYS = [
    "service_type",
    "pickup_datetime",
    "pickup_latitude",
    "pickup_longitude"
]


def exact_eligible():

    return (
        ~F.col("malformed")
        & ~F.col("unknown_service")
        & F.col("duplicate_group_id").isNotNull()
    )


def near_eligible():

    return (
        ~F.col("malformed")
        & ~F.col("unknown_service")
        & ~F.col("invalid_timestamp")
        & ~F.col("invalid_coordinate")
        & ~F.col("zero_coordinate")
    )


def duplicate_groups(df):

    exact = (
        df.filter(exact_eligible())
        .groupBy(*EXACT_KEYS)
        .count()
        .filter(F.col("count") > 1)
        .withColumnRenamed(
            "count", "exact_duplicate_count"
        )
    )

    near = (
        df.filter(near_eligible())
        .groupBy(*NEAR_KEYS)
        .count()
        .filter(F.col("count") > 1)
        .withColumnRenamed(
            "count", "near_duplicate_count"
        )
    )

    return exact, near


def attach_duplicate_counts(df, exact, near):

    df = (
        df.join(
            exact,
            EXACT_KEYS,
            "left"
        )
        .join(
            near,
            NEAR_KEYS,
            "left"
        )
    )

    return (
        df.withColumn(
            "exact_duplicate_count",
            F.when(
                exact_eligible(),
                F.coalesce(
                    F.col("exact_duplicate_count"),
                    F.lit(1)
                )
            ).otherwise(
                F.lit(None)
            ).cast("long")
        )
        .withColumn(
            "near_duplicate_count",
            F.when(
                near_eligible(),
                F.coalesce(
                    F.col("near_duplicate_count"),
                    F.lit(1)
                )
            ).otherwise(
                F.lit(None)
            ).cast("long")
        )
    )


# ============================================================
# 8. CORE PREPROCESSING PIPELINE
# ============================================================

def build_core(spark, manifest, hdfs_uri):

    spark.conf.set(
        "spark.sql.session.timeZone",
        TIMEZONE
    )

    spark.conf.set(
        "spark.sql.csv.parser.columnPruning.enabled",
        "false"
    )

    assert spark.sparkContext.master == "yarn"

    df = read_normalized_sources(
        spark,
        manifest,
        hdfs_uri
    )

    df = normalize_values(df)

    return apply_quality_rules(df)



import time
import math
import shutil

from pyspark.sql import functions as F


def run_full_etl():

    hdfs_uri, spec_file, output_path, report_file = (
        sys.argv[1:5]
    )

    spec = json.loads(
        Path(spec_file).read_text(encoding="utf-8")
    )

    manifest = spec["manifest"]
    reference = spec["reference"]

    spark = SparkSession.builder.getOrCreate()

    checks = {}
    timings = {}
    mismatches = []
    disk_observations = {}

    cached_frames = []

    report = {
        "status": "RUNNING",
        "application_id":
            spark.sparkContext.applicationId,
        "checks": checks,
        "mismatches": mismatches,
        "timing_seconds": timings,
        "disk_free_observations_bytes":
            disk_observations
    }

    def save_report():

        target = Path(report_file)

        temporary = target.with_suffix(
            ".temporary.json"
        )

        temporary.write_text(
            json.dumps(
                report,
                indent=2,
                ensure_ascii=False,
                default=str
            ),
            encoding="utf-8"
        )

        temporary.replace(target)

    def check(name, condition):

        checks[name] = bool(condition)

        print(
            name,
            "PASS" if condition else "FAIL",
            flush=True
        )

        save_report()

        if not condition:
            raise RuntimeError(
                f"FULL_ETL_ACCEPTANCE_FAILED: {name}"
            )

    def begin(name):

        report["current_stage"] = name

        save_report()

        print(
            "\nSTAGE:", name,
            flush=True
        )

        return time.perf_counter()

    def finish(name, started):

        timings[name] = round(
            time.perf_counter() - started, 3
        )

        disk_observations[name] = (
            shutil.disk_usage("/content").free
        )

        save_report()

        print(
            name,
            "SECONDS =", timings[name],
            flush=True
        )

    def cache_disk(df):

        df.persist(StorageLevel.DISK_ONLY)

        cached_frames.append(df)

        return df

    def equal_value(a, b):

        if (
            isinstance(a, float)
            and isinstance(b, float)
            and math.isnan(a)
            and math.isnan(b)
        ):
            return True

        return a == b

    def group_summary(df, count_col):

        return [
            row.asDict()
            for row in (
                df.groupBy("service_type")
                .agg(
                    F.count("*").alias("groups"),

                    F.sum(count_col)
                    .alias("rows_in_groups"),

                    F.sum(F.col(count_col) - 1)
                    .alias("excess_candidates"),

                    F.max(count_col)
                    .alias("max_multiplicity")
                )
                .orderBy("service_type")
                .collect()
            )
        ]

    def content_fingerprint(df):

        # Two differently constructed 64-bit hashes,
        # summed with Decimal to prevent long overflow.
        #
        # Order-independent and multiplicity-sensitive.
        # Not a cryptographic proof of dataset equality.

        cols = sorted(df.columns)

        serialized = F.to_json(
            F.struct(*[
                F.col(c).alias(c)
                for c in cols
            ]),
            options={
                "ignoreNullFields": "false"
            }
        )

        h1 = F.xxhash64(serialized)

        h2 = F.xxhash64(
            F.lit("task6_fingerprint_v2"),
            serialized
        )

        row = df.agg(
            F.count("*").alias("rows"),

            F.sum(
                h1.cast("decimal(38,0)")
            ).alias("hash_sum_1"),

            F.sum(
                h2.cast("decimal(38,0)")
            ).alias("hash_sum_2")

        ).first()

        return {
            "rows": row["rows"],

            "hash_sum_1":
                str(row["hash_sum_1"]),

            "hash_sum_2":
                str(row["hash_sum_2"]),

            "columns": cols
        }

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

    try:

        check(
            "spark_on_yarn",
            spark.sparkContext.master == "yarn"
        )

        check(
            "research_shuffle_configuration",
            spark.conf.get(
                "spark.sql.shuffle.partitions"
            ) == "101"
        )

        disk_observations["before_processing"] = (
            shutil.disk_usage("/content").free
        )

        # ====================================================
        # PHASE A — READ AND NORMALIZE
        # ====================================================

        started = begin("read_and_normalize")

        core = cache_disk(
            build_core(
                spark,
                manifest,
                hdfs_uri
            )
        )

        raw_count = core.count()

        report["raw_count"] = raw_count

        check(
            "full_raw_count",
            raw_count == spec["expected_rows"]
        )

        finish("read_and_normalize", started)


        # ====================================================
        # PHASE B — FILE PROFILE RECONCILIATION
        # ====================================================

        started = begin("file_reconciliation")

        file_profile = [

            r.asDict()

            for r in (
                core.groupBy(
                    "source_file",
                    "service_type"
                )
                .agg(
                    F.count("*")
                    .alias("row_count"),

                    *[
                        F.sum(
                            F.when(
                                F.col(flag), 1
                            ).otherwise(0)
                        ).alias(flag)
                        for flag in flags
                    ],

                    F.min("pickup_datetime")
                    .cast("string")
                    .alias("timestamp_min"),

                    F.max("pickup_datetime")
                    .cast("string")
                    .alias("timestamp_max"),

                    F.min("pickup_latitude")
                    .alias("latitude_min"),

                    F.max("pickup_latitude")
                    .alias("latitude_max"),

                    F.min("pickup_longitude")
                    .alias("longitude_min"),

                    F.max("pickup_longitude")
                    .alias("longitude_max")
                )
                .orderBy("source_file")
                .collect()
            )
        ]

        report["file_profile"] = file_profile

        check(
            "all_129_source_files_present",
            len(file_profile) == 129
            and {
                r["source_file"]
                for r in file_profile
            } == set(reference)
        )

        compare_fields = [
            "row_count",
            *flags,
            "timestamp_min",
            "timestamp_max",
            "latitude_min",
            "latitude_max",
            "longitude_min",
            "longitude_max"
        ]

        for actual in file_profile:

            expected = reference[
                actual["source_file"]
            ]

            if actual["service_type"] != expected["service"]:

                mismatches.append({
                    "source_file":
                        actual["source_file"],
                    "field": "service_type",
                    "expected": expected["service"],
                    "actual": actual["service_type"]
                })

            for field in compare_fields:

                if not equal_value(
                    actual[field],
                    expected[field]
                ):

                    mismatches.append({
                        "source_file":
                            actual["source_file"],
                        "field": field,
                        "expected":
                            expected[field],
                        "actual":
                            actual[field]
                    })

        check(
            "task4_full_file_profile_compatibility",
            not mismatches
        )

        finish("file_reconciliation", started)


        # ====================================================
        # PHASE C — RECORD ID AND ORDINAL VALIDATION
        # ====================================================

        started = begin("identity_validation")

        identity_profile = [
            r.asDict()
            for r in (
                core.groupBy("source_file")
                .agg(
                    F.count("*").alias("rows"),

                    F.countDistinct(
                        "source_record_ordinal"
                    ).alias("distinct_ordinals"),

                    F.min(
                        "source_record_ordinal"
                    ).alias("min_ordinal"),

                    F.max(
                        "source_record_ordinal"
                    ).alias("max_ordinal")
                )
                .collect()
            )
        ]

        report["identity_profile"] = identity_profile

        check(
            "source_ordinals_complete",
            len(identity_profile) == 129
            and all(

                r["rows"]
                == r["distinct_ordinals"]
                == r["max_ordinal"]
                == reference[
                    r["source_file"]
                ]["row_count"]

                and r["min_ordinal"] == 1

                for r in identity_profile
            )
        )

        check(
            "global_record_id_uniqueness",
            core.select(
                "record_id"
            ).distinct().count() == raw_count
        )

        finish("identity_validation", started)


        # ====================================================
        # PHASE D — GLOBAL QUALITY RECONCILIATION
        # ====================================================

        started = begin("quality_reconciliation")

        quality_counts = [

            r.asDict()

            for r in (
                core.groupBy(
                    "service_type",
                    "primary_quality_reason"
                )
                .count()
                .orderBy(
                    "service_type",
                    "primary_quality_reason"
                )
                .collect()
            )
        ]

        report["quality_counts"] = quality_counts

        actual_quality = {

            (
                r["service_type"],
                r["primary_quality_reason"]
            ): r["count"]

            for r in quality_counts
            if r["count"] != 0
        }

        expected_quality = {

            (
                r["service"],
                r["primary_quality_reason"]
            ): r["count"]

            for r in spec[
                "expected_quality_reasons"
            ]

            if r["count"] != 0
        }

        check(
            "task4_quality_reason_compatibility",
            actual_quality == expected_quality
        )

        check(
            "quality_reason_reconciliation",
            sum(actual_quality.values()) == raw_count
        )

        finish("quality_reconciliation", started)


        # ====================================================
        # PHASE E — GLOBAL DUPLICATE PROCESSING
        # ====================================================

        started = begin("global_duplicate_processing")

        exact, near = duplicate_groups(core)

        exact = cache_disk(exact)
        near = cache_disk(near)

        exact_summary = group_summary(
            exact,
            "exact_duplicate_count"
        )

        near_summary = group_summary(
            near,
            "near_duplicate_count"
        )

        report["exact_duplicate_profile"] = (
            exact_summary
        )

        report["near_duplicate_profile"] = (
            near_summary
        )

        actual_exact = {

            r["service_type"]: (
                r["groups"],
                r["rows_in_groups"],
                r["excess_candidates"],
                r["max_multiplicity"]
            )

            for r in exact_summary
        }

        expected_exact = {

            r["service"]: (
                r["duplicate_groups"],
                r["rows_in_duplicate_groups"],
                r["excess_duplicate_candidates"],
                r["maximum_multiplicity"]
            )

            for r in spec[
                "expected_exact_duplicates"
            ]

            if r["duplicate_groups"] > 0
        }

        actual_near = {

            r["service_type"]: (
                r["groups"],
                r["rows_in_groups"],
                r["excess_candidates"]
            )

            for r in near_summary
        }

        expected_near = {

            r["service"]: (
                r["candidate_groups"],
                r["rows_in_candidate_groups"],
                r["excess_candidates"]
            )

            for r in spec[
                "expected_near_duplicates"
            ]

            if r["candidate_groups"] > 0
        }

        check(
            "task4_exact_duplicate_compatibility",
            actual_exact == expected_exact
        )

        check(
            "task4_near_duplicate_compatibility",
            actual_near == expected_near
        )

        result = cache_disk(
            attach_duplicate_counts(
                core, exact, near
            )
        )

        result_count = result.count()

        check(
            "duplicate_join_no_row_expansion",
            result_count == raw_count
        )

        # Release inputs after result has
        # been materialized.

        core.unpersist(blocking=True)
        exact.unpersist(blocking=True)
        near.unpersist(blocking=True)

        finish("global_duplicate_processing", started)


        # ====================================================
        # PHASE F — ACCEPTED / REJECTED
        # ====================================================

        started = begin("accepted_rejected")

        accepted = result.filter(
            F.col("primary_quality_reason")
            == "CORE_VALID"
        ).drop("rejected_raw_csv")

        rejected = result.filter(
            F.col("primary_quality_reason")
            != "CORE_VALID"
        )

        service_counts = [

            r.asDict()

            for r in (
                result.groupBy("service_type")
                .agg(
                    F.count("*").alias("raw"),

                    F.sum(
                        F.when(
                            F.col(
                                "primary_quality_reason"
                            ) == "CORE_VALID", 1
                        ).otherwise(0)
                    ).alias("accepted"),

                    F.sum(
                        F.when(
                            F.col(
                                "primary_quality_reason"
                            ) != "CORE_VALID", 1
                        ).otherwise(0)
                    ).alias("rejected")
                )
                .collect()
            )
        ]

        actual_service_counts = {

            r["service_type"]: {
                "raw": r["raw"],
                "accepted": r["accepted"],
                "rejected": r["rejected"]
            }

            for r in service_counts
        }

        report["service_counts"] = service_counts

        check(
            "service_level_reconciliation",
            actual_service_counts
            == spec["expected_service_counts"]
        )

        accepted_count = sum(
            r["accepted"]
            for r in service_counts
        )

        rejected_count = sum(
            r["rejected"]
            for r in service_counts
        )

        report["counts"] = {
            "raw": raw_count,
            "accepted": accepted_count,
            "rejected": rejected_count
        }

        check(
            "accepted_expected_count",
            accepted_count
            == spec["expected_accepted"]
        )

        check(
            "rejected_expected_count",
            rejected_count
            == spec["expected_rejected"]
        )

        check(
            "raw_accepted_rejected_reconciliation",
            raw_count
            == accepted_count + rejected_count
        )

        # Per-file ETL accounting.

        etl_counts = [
            r.asDict()
            for r in (
                result.groupBy(
                    "source_file",
                    "service_type"
                )
                .agg(
                    F.count("*").alias("raw"),

                    F.sum(
                        F.when(
                            F.col(
                                "primary_quality_reason"
                            ) == "CORE_VALID", 1
                        ).otherwise(0)
                    ).alias("accepted"),

                    F.sum(
                        F.when(
                            F.col(
                                "primary_quality_reason"
                            ) != "CORE_VALID", 1
                        ).otherwise(0)
                    ).alias("rejected")
                )
                .orderBy("source_file")
                .collect()
            )
        ]

        report["etl_counts"] = etl_counts

        check(
            "per_file_reconciliation",

            len(etl_counts) == 129

            and all(
                r["raw"]
                == r["accepted"] + r["rejected"]
                == reference[
                    r["source_file"]
                ]["row_count"]

                for r in etl_counts
            )
        )

        required_columns = [
            "record_id",
            "source_file",
            "source_record_ordinal",
            "pickup_datetime",
            "pickup_latitude",
            "pickup_longitude",
            "service_type",
            "pickup_month",
            "duplicate_group_id",
            "label",
            "exact_duplicate_count",
            "near_duplicate_count"
        ]

        null_condition = reduce(
            lambda a, b: a | b,
            [
                F.col(c).isNull()
                for c in required_columns
            ]
        )

        check(
            "accepted_required_fields_not_null",

            accepted.filter(
                null_condition
            ).count() == 0
        )

        check(
            "rejected_raw_record_preserved",

            rejected.filter(
                F.col("rejected_raw_csv").isNull()
            ).count() == 0
        )

        month_service_counts = [
            r.asDict()
            for r in (
                accepted.groupBy(
                    "pickup_month",
                    "service_type"
                )
                .count()
                .orderBy(
                    "pickup_month",
                    "service_type"
                )
                .collect()
            )
        ]

        report["month_service_counts"] = (
            month_service_counts
        )

        expected_pairs = {

            (f"2014-{month:02d}", service)

            for month in range(4, 10)

            for service in [
                "yellow", "green", "uber"
            ]
        }

        actual_pairs = {

            (
                r["pickup_month"],
                r["service_type"]
            )

            for r in month_service_counts
        }

        check(
            "all_18_service_month_pairs",
            actual_pairs == expected_pairs
        )

        finish("accepted_rejected", started)


        # ====================================================
        # PHASE G — OUTPUT FINGERPRINTS
        # ====================================================

        started = begin("prewrite_fingerprints")

        accepted_fingerprint = content_fingerprint(
            accepted
        )

        rejected_fingerprint = content_fingerprint(
            rejected
        )

        report["prewrite_fingerprints"] = {
            "accepted": accepted_fingerprint,
            "rejected": rejected_fingerprint
        }

        finish("prewrite_fingerprints", started)


        # ====================================================
        # PHASE H — ADAPTIVE PARQUET WRITE
        # ====================================================

        started = begin("parquet_write")

        target_bytes = spec["target_parquet_bytes"]

        bytes_per_row = spec[
            "accepted_bytes_per_row"
        ]

        bucket_plan = []

        for row in month_service_counts:

            estimated_bytes = (
                row["count"] * bytes_per_row
            )

            bucket_count = max(
                1,
                math.ceil(
                    estimated_bytes / target_bytes
                )
            )

            bucket_plan.append({

                "pickup_month":
                    row["pickup_month"],

                "service_type":
                    row["service_type"],

                "rows":
                    row["count"],

                "estimated_bytes":
                    int(estimated_bytes),

                "_bucket_count":
                    bucket_count
            })

        report["write_bucket_plan"] = bucket_plan

        # 18-row metadata table only.
        bucket_df = spark.createDataFrame(
            [
                (
                    r["pickup_month"],
                    r["service_type"],
                    r["_bucket_count"]
                )

                for r in bucket_plan
            ],
            """
            pickup_month STRING,
            service_type STRING,
            _bucket_count INT
            """
        )

        total_buckets = sum(
            r["_bucket_count"]
            for r in bucket_plan
        )

        write_partitions = max(
            101, total_buckets
        )

        report["write_partitions"] = (
            write_partitions
        )

        accepted_to_write = (

            accepted.join(
                F.broadcast(bucket_df),
                ["pickup_month", "service_type"],
                "inner"
            )
            .withColumn(
                "_write_bucket",
                F.pmod(
                    F.xxhash64("record_id"),
                    F.col("_bucket_count")
                )
            )
            .repartition(
                write_partitions,
                "pickup_month",
                "service_type",
                "_write_bucket"
            )
            .drop(
                "_write_bucket",
                "_bucket_count"
            )
        )

        # Max records is an additional file-size
        # safeguard, not an exact byte limit.

        accepted_max_records = max(
            1,
            int(
                target_bytes / bytes_per_row
            )
        )

        rejected_bpr = spec[
            "rejected_bytes_per_row"
        ]

        rejected_partitions = max(
            4,
            math.ceil(
                rejected_count
                * rejected_bpr
                / target_bytes
            )
        )

        accepted_path = output_path + "/accepted"
        rejected_path = output_path + "/rejected"

        (
            accepted_to_write.write
            .mode("errorifexists")
            .partitionBy(
                "pickup_month",
                "service_type"
            )
            .option(
                "compression", "snappy"
            )
            .option(
                "maxRecordsPerFile",
                accepted_max_records
            )
            .parquet(accepted_path)
        )

        (
            rejected.repartition(
                rejected_partitions
            )
            .write
            .mode("errorifexists")
            .option(
                "compression", "snappy"
            )
            .parquet(rejected_path)
        )

        # Save schema before releasing the result cache.

        accepted_schema = dict(accepted.dtypes)
        rejected_schema = dict(rejected.dtypes)

        result.unpersist(blocking=True)

        finish("parquet_write", started)


        # ====================================================
        # PHASE I — PARQUET READ-BACK
        # ====================================================

        started = begin("parquet_readback")

        accepted_read = spark.read.parquet(
            accepted_path
        )

        rejected_read = spark.read.parquet(
            rejected_path
        )

        check(
            "accepted_parquet_schema",
            dict(accepted_read.dtypes)
            == accepted_schema
        )

        check(
            "rejected_parquet_schema",
            dict(rejected_read.dtypes)
            == rejected_schema
        )

        restored_accepted_fp = (
            content_fingerprint(accepted_read)
        )

        restored_rejected_fp = (
            content_fingerprint(rejected_read)
        )

        report["readback_fingerprints"] = {
            "accepted": restored_accepted_fp,
            "rejected": restored_rejected_fp
        }

        check(
            "accepted_parquet_count",
            restored_accepted_fp["rows"]
            == accepted_count
        )

        check(
            "rejected_parquet_count",
            restored_rejected_fp["rows"]
            == rejected_count
        )

        check(
            "accepted_parquet_fingerprint",
            restored_accepted_fp
            == accepted_fingerprint
        )

        check(
            "rejected_parquet_fingerprint",
            restored_rejected_fp
            == rejected_fingerprint
        )

        restored_pairs = {
            (
                r["pickup_month"],
                r["service_type"]
            ): r["count"]

            for r in (
                accepted_read.groupBy(
                    "pickup_month",
                    "service_type"
                ).count().collect()
            )
        }

        original_pairs = {
            (
                r["pickup_month"],
                r["service_type"]
            ): r["count"]

            for r in month_service_counts
        }

        check(
            "parquet_partition_counts",
            restored_pairs == original_pairs
        )

        finish("parquet_readback", started)

        report["accepted_schema"] = (
            accepted_read.dtypes
        )

        report["rejected_schema"] = (
            rejected_read.dtypes
        )

        report["duplicate_scope"] = (
            "ALL_129_RAW_FILES"
        )

        report["content_validation_method"] = (
            "COUNT_SCHEMA_DUAL_HASH_MULTISET"
        )

        report["exact_full_schema_except_all"] = False

        report["output_path"] = output_path

        report["status"] = "PASS"

        report["current_stage"] = "COMPLETE"

        save_report()

        print(
            "FULL_ETL_STATUS = PASS",
            flush=True
        )

    except Exception as exc:

        report["status"] = "FAIL"

        report["error"] = repr(exc)

        save_report()

        raise

    finally:

        for frame in reversed(cached_frames):

            frame.unpersist()

        spark.stop()


if __name__ == "__main__":
    run_full_etl()
