
"""Spatial grid labeling for Taxi Big Data.

Research Protocol v1.0:
- Raw decimal coordinates.
- HALF_UP to three decimal places.
- Integer grid indices.
- No filtering, joining or deduplication.
"""

import re

from decimal import Decimal, InvalidOperation
from fractions import Fraction


GRID_VERSION = "1.0"
GRID_DECIMAL_PLACES = 3
GRID_MULTIPLIER = 1000

REGION_COLUMNS = (
    "region_lat_idx",
    "region_lon_idx",
    "region_id"
)

# Ordinary decimal notation, including signs and
# decimals without a leading integer.
PLAIN_DECIMAL_PATTERN = (
    r"^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)$"
)


def coordinate_to_index(raw_value, max_abs):
    """Exact decimal reference implementation."""

    if raw_value is None:
        raise ValueError("Missing coordinate")

    if not isinstance(raw_value, str):
        raise TypeError(
            "Raw coordinate must be a string"
        )

    try:
        coordinate = Decimal(raw_value.strip())

    except InvalidOperation as error:
        raise ValueError(
            f"Invalid coordinate: {raw_value!r}"
        ) from error

    if not coordinate.is_finite():
        raise ValueError("Non-finite coordinate")

    # Fraction preserves the exact Decimal value and
    # avoids rounding by the Decimal context.
    exact = Fraction(coordinate)

    if abs(exact) > max_abs:
        raise ValueError(
            f"Coordinate outside range: {raw_value!r}"
        )

    scaled = abs(exact) * GRID_MULTIPLIER

    magnitude, remainder = divmod(
        scaled.numerator,
        scaled.denominator
    )

    if remainder * 2 >= scaled.denominator:
        magnitude += 1

    return -magnitude if exact < 0 else magnitude


def make_region_id(latitude_raw, longitude_raw):

    lat_idx = coordinate_to_index(
        latitude_raw, 90
    )

    lon_idx = coordinate_to_index(
        longitude_raw, 180
    )

    return f"{lat_idx}_{lon_idx}"


def spark_grid_index(column_name, max_abs):
    """Spark SQL expression using raw decimal digits.

    The fourth fractional digit determines rounding.
    No binary floating-point rounding is used.

    Unsupported notation returns NULL and must be
    detected by downstream acceptance checks.
    """

    from pyspark.sql import functions as F

    if max_abs not in (90, 180):
        raise ValueError("Unsupported coordinate range")

    raw = F.trim(F.col(column_name))

    valid_format = raw.rlike(
        PLAIN_DECIMAL_PATTERN
    )

    unsigned = F.regexp_replace(
        raw, r"^[+-]", ""
    )

    integer_part = F.regexp_extract(
        unsigned, r"^([0-9]*)", 1
    )

    # Remove leading zeros before integer casting.
    integer_part = F.regexp_replace(
        integer_part, r"^0+", ""
    )

    integer_part = F.when(
        integer_part == "", F.lit("0")
    ).otherwise(integer_part)

    fraction_part = F.regexp_extract(
        unsigned, r"\.([0-9]*)$", 1
    )

    padded_fraction = F.rpad(
        fraction_part, 4, "0"
    )

    # Safe casts prevent malformed or huge values
    # from triggering ANSI overflow exceptions.
    whole = integer_part.try_cast("int")

    fraction3 = F.substring(
        padded_fraction, 1, 3
    ).try_cast("int")

    fourth_digit = F.substring(
        padded_fraction, 4, 1
    ).try_cast("int")

    magnitude = (
        whole.cast("long") * GRID_MULTIPLIER
        + fraction3
        + F.when(
            fourth_digit >= 5, F.lit(1)
        ).otherwise(F.lit(0))
    )

    fraction_is_zero = (
        ~fraction_part.rlike("[1-9]")
    )

    valid_range = (
        (whole < max_abs)
        | (
            (whole == max_abs)
            & fraction_is_zero
        )
    )

    signed_index = F.when(
        raw.startswith("-"),
        -magnitude
    ).otherwise(magnitude)

    return F.when(
        valid_format & valid_range,
        signed_index.cast("int")
    ).otherwise(
        F.lit(None).cast("int")
    )


def assign_grid_regions(df):
    """Append three region columns without changing rows."""

    from pyspark.sql import functions as F

    required = {
        "pickup_latitude_raw",
        "pickup_longitude_raw"
    }

    missing = required - set(df.columns)

    if missing:
        raise ValueError(
            f"Missing coordinate columns: {sorted(missing)}"
        )

    collisions = (
        set(REGION_COLUMNS) & set(df.columns)
    )

    if collisions:
        raise ValueError(
            f"Region columns already exist: "
            f"{sorted(collisions)}"
        )

    result = (
        df.withColumn(
            "region_lat_idx",
            spark_grid_index(
                "pickup_latitude_raw", 90
            )
        )
        .withColumn(
            "region_lon_idx",
            spark_grid_index(
                "pickup_longitude_raw", 180
            )
        )
    )

    return result.withColumn(
        "region_id",

        F.when(
            F.col("region_lat_idx").isNotNull()
            & F.col("region_lon_idx").isNotNull(),

            F.concat(
                F.col("region_lat_idx").cast("string"),
                F.lit("_"),
                F.col("region_lon_idx").cast("string")
            )
        ).otherwise(
            F.lit(None).cast("string")
        )
    )
