
import sys
import os
import csv
import json
import math

from datetime import datetime
from collections import Counter
from urllib.parse import urlsplit

with open("schema_lookup.json", encoding="utf-8") as f:
    lookup = json.load(f)

# Hadoop cung cấp tên file nguồn của input split.
input_file = (
    os.environ.get("mapreduce_map_input_file")
    or os.environ.get("map_input_file")
)

if not input_file:
    raise RuntimeError("Missing MapReduce input file")

path = urlsplit(input_file).path

if path not in lookup:
    raise RuntimeError("Unknown input file: " + path)

meta = lookup[path]
service = meta["service"]
columns = meta["columns"]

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

ts_name, lat_name, lon_name = mapping[service]

ts_idx = columns.index(ts_name)
lat_idx = columns.index(lat_name)
lon_idx = columns.index(lon_name)

START = datetime(2014, 4, 1)
END = datetime(2014, 10, 1)

FLAGS = [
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

counter = Counter()

# Bảo đảm cả các chỉ số bằng 0 đều có output.
for flag in ["row_count"] + FLAGS:
    counter[("FILE", path, service, flag)] = 0


def missing(value):
    return value is None or value.strip() == ""


def parse_timestamp(value):

    if missing(value):
        return None

    value = value.strip()

    try:
        if service == "uber":
            return datetime.strptime(
                value,
                "%m/%d/%Y %H:%M:%S"
            )

        return datetime.strptime(
            value.replace("T", " "),
            "%Y-%m-%d %H:%M:%S"
        )

    except ValueError:

        if service != "uber":
            try:
                return datetime.strptime(
                    value.replace("T", " "),
                    "%Y-%m-%d %H:%M:%S.%f"
                )
            except ValueError:
                pass

        return None


def parse_number(value):

    if missing(value):
        return None

    try:
        return float(value.strip())
    except (ValueError, OverflowError):
        return None


def invalid_number(value, lower, upper):

    return (
        value is None
        or not math.isfinite(value)
        or value < lower
        or value > upper
    )


headers_skipped = 0

for line in sys.stdin:

    # Hadoop TextInputFormat xử lý theo dòng.
    line = line.rstrip("\r\n")

    if not line:
        continue

    malformed = False

    try:
        fields = next(csv.reader([line], strict=True))
    except csv.Error:
        fields = []
        malformed = True

    # Nhận diện header theo schema chính thức.
    if fields:
        fields[0] = fields[0].lstrip("\ufeff")

    if fields == columns:
        headers_skipped += 1
        continue

    # Giữ semantics gần Spark CSV:
    # thiếu cột -> null; thừa cột -> bỏ token thừa.
    # Đồng thời ghi nhận chênh lệch số cột riêng.
    if len(fields) != len(columns):
        counter[
            ("PARSER", path, service, "column_count_mismatch")
        ] += 1

    fields = (
        fields + [None] * len(columns)
    )[:len(columns)]

    ts_raw = fields[ts_idx]
    lat_raw = fields[lat_idx]
    lon_raw = fields[lon_idx]

    timestamp = parse_timestamp(ts_raw)
    latitude = parse_number(lat_raw)
    longitude = parse_number(lon_raw)

    invalid_timestamp = timestamp is None

    out_of_scope_time = (
        timestamp is not None
        and not (START <= timestamp < END)
    )

    invalid_coordinate = (
        invalid_number(latitude, -90.0, 90.0)
        or invalid_number(longitude, -180.0, 180.0)
    )

    zero_coordinate = (
        latitude == 0 or longitude == 0
    )

    outside_bbox = (
        not invalid_coordinate
        and not zero_coordinate
        and (
            not 40.0 <= latitude <= 41.5
            or not -75.0 <= longitude <= -73.0
        )
    )

    flags = {
        "malformed": malformed,
        "missing_timestamp": missing(ts_raw),
        "invalid_timestamp": invalid_timestamp,
        "out_of_scope_time": out_of_scope_time,
        "missing_latitude": missing(lat_raw),
        "missing_longitude": missing(lon_raw),
        "invalid_coordinate": invalid_coordinate,
        "zero_coordinate": zero_coordinate,
        "outside_diagnostic_bbox": outside_bbox
    }

    counter[
        ("FILE", path, service, "row_count")
    ] += 1

    for flag, value in flags.items():
        if value:
            counter[("FILE", path, service, flag)] += 1

    month = (
        timestamp.strftime("%Y-%m")
        if timestamp is not None
        else "__NULL__"
    )

    counter[("MONTH", service, month)] += 1

    if malformed:
        reason = "MALFORMED_RECORD"

    elif invalid_timestamp:
        reason = "INVALID_TIMESTAMP"

    elif out_of_scope_time:
        reason = "OUT_OF_SCOPE_TIME"

    elif invalid_coordinate:
        reason = "INVALID_COORDINATE"

    elif zero_coordinate:
        reason = "ZERO_COORDINATE"

    else:
        reason = "CORE_VALID"

    counter[("QUALITY", service, reason)] += 1

    for field, value in zip(columns, fields):
        if missing(value):
            counter[("MISSING", service, field)] += 1

counter[
    ("PARSER", path, service, "headers_skipped")
] += headers_skipped

# Local aggregation giúp giảm lượng dữ liệu shuffle.
# Không phát từng bản ghi raw qua network.

for key, value in counter.items():
    print(
        json.dumps(key, separators=(",", ":"))
        + "\t"
        + str(value)
    )
