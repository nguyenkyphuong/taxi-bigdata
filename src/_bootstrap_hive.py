HIVE_RUNTIME_V2 = DR_ROOT / "hive"

HIVE_RUNTIME_V2.mkdir(
    parents=True,
    exist_ok=True
)

HIVE_METASTORE_V2 = (
    HIVE_RUNTIME_V2 / "metastore_db"
)

HIVE_WAREHOUSE_V2 = (
    HDFS_URI_V2 + "/taxi-bigdata/warehouse"
)

HIVE_SETTINGS_V2 = {

    **SPARK_SETTINGS_V2,

    "spark.sql.catalogImplementation": "hive",

    "spark.sql.hive.metastore.version": "2.3.10",

    "spark.sql.hive.metastore.jars": "builtin",

    "spark.sql.warehouse.dir":
        HIVE_WAREHOUSE_V2,

    "spark.hadoop.javax.jdo.option.ConnectionURL": (

        "jdbc:derby:;databaseName="

        + str(HIVE_METASTORE_V2)

        + ";create=true"
    ),

    "spark.hadoop.javax.jdo.option.ConnectionDriverName":

        "org.apache.derby.jdbc.EmbeddedDriver",

    "spark.hadoop.hive.metastore.uris": "",

    "spark.hadoop.hive.metastore.schema.verification":

        "false",

    "spark.hadoop.datanucleus.schema.autoCreateAll":

        "true",

    "spark.hadoop.hive.exec.scratchdir":

        "/taxi-system/hive-scratch",

    "spark.hadoop.hive.exec.local.scratchdir":

        str(HIVE_RUNTIME_V2 / "scratch"),

    "spark.eventLog.enabled": "true"
}

run_cluster_command(

    "hdfs",
    "dfs",
    "-mkdir",
    "-p",
    "/taxi-bigdata/warehouse",
    "/taxi-system/hive-scratch"
)

print("Hive catalog: ENABLED")
print("Metastore:", HIVE_METASTORE_V2)
print("Warehouse:", HIVE_WAREHOUSE_V2)
print("Metastore type: EMBEDDED DERBY")

# ==================================================
