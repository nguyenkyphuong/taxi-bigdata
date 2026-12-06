
"""Portable Hive external-table metadata recovery."""

import re

from urllib.parse import urlsplit

from pyspark.sql.types import StructType


ALLOWED_DATABASES = {
    "taxi_bigdata",
    "taxi_smoke_test"
}

ALLOWED_ROOTS = {
    "processed": "/taxi-bigdata/processed",
    "snapshot": "/taxi-bigdata/snapshots",
    "features": "/taxi-bigdata/features",
    "smoke": "/taxi-bigdata/smoke_tests"
}


def validate_identifier(value):

    if not isinstance(value, str):
        raise ValueError("Invalid SQL identifier.")

    if not re.fullmatch(
        r"[A-Za-z_][A-Za-z0-9_]*",
        value
    ):
        raise ValueError(
            f"Invalid SQL identifier: {value}"
        )

    return value


def qualified_table(database, table):

    if database not in ALLOWED_DATABASES:
        raise ValueError("Database not permitted.")

    validate_identifier(database)
    validate_identifier(table)

    return f"`{database}`.`{table}`"


def normalize_hdfs_path(
    path,
    category,
    current_hdfs_uri
):

    if category not in ALLOWED_ROOTS:
        raise ValueError("Unsupported category.")

    if not isinstance(path, str):
        raise ValueError("Invalid HDFS path.")

    if path.startswith("hdfs://"):

        parsed = urlsplit(path)

        authority = (
            f"{parsed.scheme}://{parsed.netloc}"
        )

        if authority != current_hdfs_uri:
            raise ValueError("Unexpected HDFS authority.")

        if parsed.query or parsed.fragment:
            raise ValueError("Invalid HDFS URI.")

        path = parsed.path

    if not path.startswith("/"):
        raise ValueError("Absolute HDFS path required.")

    if not all(
        re.fullmatch(
            r"[A-Za-z0-9_][A-Za-z0-9_.=-]*",
            part
        )
        for part in path.split("/")[1:]
    ):
        raise ValueError("Invalid HDFS path segments.")

    if not path.startswith(
        ALLOWED_ROOTS[category] + "/"
    ):
        raise ValueError("Path outside permitted root.")

    return path


def sql_type(data_type):

    name = data_type.simpleString()

    primitive_types = {
        "string",
        "boolean",
        "tinyint",
        "smallint",
        "int",
        "bigint",
        "float",
        "double",
        "date",
        "timestamp",
        "binary"
    }

    if name in primitive_types:
        return name.upper()

    if re.fullmatch(
        r"decimal\(\d+,\d+\)",
        name
    ):
        return name.upper()

    raise ValueError(
        f"Unsupported Hive data type: {name}"
    )


def describe_properties(spark, qualified):

    rows = spark.sql(
        f"DESCRIBE TABLE EXTENDED {qualified}"
    ).collect()

    return {
        row["col_name"].strip():
            (row["data_type"] or "").strip()

        for row in rows

        if row["col_name"]
    }


def capture_table_metadata(
    spark,
    database,
    table,
    category,
    current_hdfs_uri
):

    qualified = qualified_table(
        database, table
    )

    info = spark.catalog.getTable(
        f"{database}.{table}"
    )

    if info.tableType != "EXTERNAL":
        raise ValueError(
            "Only external tables are supported."
        )

    columns = spark.catalog.listColumns(
        f"{database}.{table}"
    )

    if any(
        column.isPartition
        for column in columns
    ):
        raise ValueError(
            "Partitioned tables are not supported."
        )

    properties = describe_properties(
        spark,
        qualified
    )

    input_format = properties.get(
        "InputFormat", ""
    )

    if "parquet" not in input_format.lower():
        raise ValueError(
            "Only Hive Parquet tables are supported."
        )

    location = properties["Location"]

    relative_path = normalize_hdfs_path(
        location,
        category,
        current_hdfs_uri
    )

    schema = spark.table(qualified).schema

    for field in schema.fields:
        validate_identifier(field.name)
        sql_type(field.dataType)

    purge_rows = spark.sql(
        f"SHOW TBLPROPERTIES {qualified}"
    ).collect()

    table_properties = {
        row[0]: row[1]
        for row in purge_rows
    }

    if table_properties.get(
        "external.table.purge", "false"
    ).lower() != "false":
        raise ValueError(
            "Unsafe external-table purge policy."
        )

    return {
        "metadata_version": "2.0",
        "database": database,
        "table": table,
        "category": category,
        "table_type": "EXTERNAL",
        "format": "PARQUET",
        "partitioned": False,
        "external_table_purge": False,
        "schema_json": schema.jsonValue(),
        "hdfs_path": relative_path,
        "source_hdfs_uri": current_hdfs_uri
    }


def build_external_table_ddl(
    metadata,
    current_hdfs_uri,
    hdfs_path=None,
    database=None,
    table=None
):

    if metadata["metadata_version"] != "2.0":
        raise ValueError("Unsupported metadata version.")

    if (
        metadata["table_type"] != "EXTERNAL"
        or metadata["format"] != "PARQUET"
        or metadata["partitioned"]
        or metadata["external_table_purge"]
    ):
        raise ValueError("Unsafe table metadata.")

    database = database or metadata["database"]
    table = table or metadata["table"]

    qualified = qualified_table(
        database, table
    )

    path = normalize_hdfs_path(
        hdfs_path or metadata["hdfs_path"],
        metadata["category"],
        current_hdfs_uri
    )

    parsed_uri = urlsplit(current_hdfs_uri)

    if (
        parsed_uri.scheme != "hdfs"
        or parsed_uri.hostname != "127.0.0.1"
        or parsed_uri.port is None
        or parsed_uri.path
        or parsed_uri.query
        or parsed_uri.fragment
        or parsed_uri.username
        or parsed_uri.password
    ):
        raise ValueError("Invalid runtime HDFS URI.")

    location = current_hdfs_uri + path

    schema = StructType.fromJson(
        metadata["schema_json"]
    )

    columns = []

    for field in schema.fields:

        name = validate_identifier(
            field.name
        )

        columns.append(
            f"`{name}` {sql_type(field.dataType)}"
        )

    if not columns:
        raise ValueError("Empty table schema.")

    column_sql = ",\n    ".join(columns)

    return (
        f"CREATE EXTERNAL TABLE {qualified} (\n"
        f"    {column_sql}\n"
        f")\n"
        f"STORED AS PARQUET\n"
        f"LOCATION '{location}'\n"
        f"TBLPROPERTIES "
        f"('external.table.purge'='false')"
    )


def restore_external_table(
    spark,
    metadata,
    current_hdfs_uri,
    hdfs_path=None,
    database=None,
    table=None
):

    database = database or metadata["database"]
    table = table or metadata["table"]

    qualified_table(database, table)

    full_name = f"{database}.{table}"

    if spark.catalog.tableExists(full_name):
        raise FileExistsError(full_name)

    path = normalize_hdfs_path(
        hdfs_path or metadata["hdfs_path"],
        metadata["category"],
        current_hdfs_uri
    )

    location = current_hdfs_uri + path

    # Require existing readable Parquet data
    # before registering the external table.

    physical_schema = (
        spark.read.parquet(location).schema
    )

    expected_schema = StructType.fromJson(
        metadata["schema_json"]
    )

    physical_columns = [
        (field.name, field.dataType)
        for field in physical_schema.fields
    ]

    expected_columns = [
        (field.name, field.dataType)
        for field in expected_schema.fields
    ]

    if physical_columns != expected_columns:
        raise ValueError(
            "Physical Parquet schema mismatch."
        )

    ddl = build_external_table_ddl(
        metadata,
        current_hdfs_uri,
        hdfs_path=path,
        database=database,
        table=table
    )

    spark.sql(ddl)

    info = spark.catalog.getTable(full_name)

    if info.tableType != "EXTERNAL":
        raise RuntimeError(
            "Restored table is not external."
        )

    actual_metadata = capture_table_metadata(
        spark,
        database,
        table,
        metadata["category"],
        current_hdfs_uri
    )

    if actual_metadata["hdfs_path"] != path:
        raise RuntimeError(
            "Restored location mismatch."
        )

    actual_schema = StructType.fromJson(
        actual_metadata["schema_json"]
    )

    actual_columns = [
        (field.name, field.dataType)
        for field in actual_schema.fields
    ]

    if actual_columns != expected_columns:
        raise RuntimeError(
            "Restored schema mismatch."
        )

    return {
        "status": "PASS",
        "table": full_name,
        "location": location,
        "metadata": actual_metadata,
        "ddl": ddl
    }
