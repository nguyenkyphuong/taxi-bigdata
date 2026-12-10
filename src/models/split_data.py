
"""Deterministic grouped split for Taxi Big Data.

Research Protocol V1.0:
- Monthly train/test split: 80/20.
- Training-only fit/validation split: 80/20.
- Stable SHA256 assignment.
- Exact duplicates remain in the same subset.
- No sampling, filtering or deduplication.
"""

import hashlib
import re


SPLIT_VERSION = "1.0"
SEED = 2026

HASH_HEX_LENGTH = 15
HASH_SPACE = 16 ** HASH_HEX_LENGTH

MONTHS = tuple(
    f"2014-{month:02d}"
    for month in range(4, 10)
)

GROUP_ID_PATTERN = r"^[0-9a-f]{64}$"

OUTPUT_COLUMNS = (
    "record_id",
    "duplicate_group_id",
    "pickup_month",
    "pickup_latitude",
    "pickup_longitude",
    "label",
    "region_id",
    "split",
    "train_subset"
)


# ============================================================
# 1. PYTHON REFERENCE IMPLEMENTATION
# ============================================================

def hash_integer(month, group_id, salt):

    if month not in MONTHS:
        raise ValueError("Unsupported research month")

    if not isinstance(group_id, str):
        raise ValueError("Invalid duplicate group ID")

    if not re.fullmatch(GROUP_ID_PATTERN, group_id):
        raise ValueError("Invalid duplicate group ID")

    if salt not in ("split", "validation"):
        raise ValueError("Unsupported split salt")

    payload = f"{SEED}|{salt}|{month}|{group_id}"

    digest = hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()

    return int(digest[:HASH_HEX_LENGTH], 16)


def is_eighty_percent(hash_value):

    if not 0 <= hash_value < HASH_SPACE:
        raise ValueError("Hash outside permitted range")

    # Exact integer equivalent of:
    # hash_value / HASH_SPACE < 0.8

    return 5 * hash_value < 4 * HASH_SPACE


def assign_reference(month, group_id):

    split_hash = hash_integer(
        month, group_id, "split"
    )

    if not is_eighty_percent(split_hash):
        return "test", None

    validation_hash = hash_integer(
        month, group_id, "validation"
    )

    train_subset = (
        "fit"
        if is_eighty_percent(validation_hash)
        else "validation"
    )

    return "train", train_subset


# ============================================================
# 2. SPARK SQL IMPLEMENTATION
# ============================================================

def spark_hash_integer(salt):

    from pyspark.sql import functions as F

    if salt not in ("split", "validation"):
        raise ValueError("Unsupported split salt")

    payload = F.concat(
        F.lit(f"{SEED}|{salt}|"),
        F.col("pickup_month"),
        F.lit("|"),
        F.col("duplicate_group_id")
    )

    return F.conv(
        F.substring(
            F.sha2(payload, 256),
            1,
            HASH_HEX_LENGTH
        ),
        16,
        10
    ).cast("long")


def spark_eighty_percent(hash_column):

    from pyspark.sql import functions as F

    return (
        hash_column * F.lit(5)
        < F.lit(4 * HASH_SPACE)
    )


def assign_splits(df):

    """Append split and train_subset without changing rows."""

    from pyspark.sql import functions as F

    required = {
        "pickup_month",
        "duplicate_group_id"
    }

    missing = required - set(df.columns)

    if missing:
        raise ValueError(
            f"Missing required columns: {sorted(missing)}"
        )

    reserved = {
        "split",
        "train_subset",
        "_split_hash",
        "_validation_hash"
    }

    collisions = reserved & set(df.columns)

    if collisions:
        raise ValueError(
            f"Split column collisions: {sorted(collisions)}"
        )

    valid = F.coalesce(
        F.col("pickup_month").isin(*MONTHS)
        & F.col("duplicate_group_id").rlike(
            GROUP_ID_PATTERN
        ),
        F.lit(False)
    )

    result = (
        df.withColumn(
            "_split_hash",
            spark_hash_integer("split")
        )
        .withColumn(
            "split",
            F.when(
                ~valid,
                F.lit(None).cast("string")
            )
            .when(
                spark_eighty_percent(
                    F.col("_split_hash")
                ),
                F.lit("train")
            )
            .otherwise(F.lit("test"))
        )
        .withColumn(
            "_validation_hash",
            F.when(
                F.col("split") == "train",
                spark_hash_integer("validation")
            )
        )
        .withColumn(
            "train_subset",
            F.when(
                F.col("split") == "train",
                F.when(
                    spark_eighty_percent(
                        F.col("_validation_hash")
                    ),
                    F.lit("fit")
                )
                .otherwise(F.lit("validation"))
            )
            .otherwise(
                F.lit(None).cast("string")
            )
        )
        .drop(
            "_split_hash",
            "_validation_hash"
        )
    )

    return result
