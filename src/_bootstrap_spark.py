# CELL 2C — SPARK ON YARN VALIDATION

import os
import sys
import re
import json
import time
import uuid
import subprocess
import tempfile
import signal
import zipfile

from pathlib import Path

d2c_start = time.perf_counter()

assert DISTRIBUTED_HADOOP_RESULT["status"] == "PASS"

verify_processes_alive()

# ==================================================
# 1. VERIFY CLUSTER STATE
# ==================================================

print("===== 1. CLUSTER HEALTH =====")

assert len(get_live_datanodes()) == 3

assert len(get_running_nodemanagers()) == 3

assert len(DISTRIBUTED_PROCESSES) == 10

assert psutil.virtual_memory().available / GiB >= 30

print("DataNodes: 3/3 LIVE")
print("NodeManagers: 3/3 RUNNING")
print("Hadoop daemons: 10/10 RUNNING")
print("HDFS URI:", HDFS_URI_V2)

# ==================================================
# 2. PROTECT EXISTING PROJECT
# ==================================================

print("\n===== 2. PROJECT PROTECTION =====")

for relative_path, expected_hash in (
    DISTRIBUTED_PREFLIGHT_RESULT[
        "protected_hashes"
    ].items()
):

    assert protected_file_sha256(
        ROOT / relative_path
    ) == expected_hash

print("Protected project files: PASS")

# ==================================================
# 3. PREPARE SPARK ENVIRONMENT
# ==================================================

print("\n===== 3. SPARK YARN ENVIRONMENT =====")

DJAVA17 = Path(
    DISTRIBUTED_SOFTWARE_RESULT["java17_home"]
)

DSPARK_HOME = Path(
    DISTRIBUTED_SOFTWARE_RESULT["spark_home"]
)

SPARK_RUNTIME_V2 = DR_ROOT / "spark"

SPARK_CONF_V2 = SPARK_RUNTIME_V2 / "conf"

SPARK_LOGS_V2 = SPARK_RUNTIME_V2 / "logs"

for directory in [

    SPARK_RUNTIME_V2,
    SPARK_CONF_V2,
    SPARK_LOGS_V2
]:

    directory.mkdir(
        parents=True,
        exist_ok=True
    )

SPARK_ENV_V2 = MASTER_ENV.copy()

SPARK_ENV_V2.update({

    "JAVA_HOME": str(DJAVA17),

    "SPARK_HOME": str(DSPARK_HOME),

    "SPARK_CONF_DIR": str(SPARK_CONF_V2),

    "HADOOP_CONF_DIR": str(MASTER_CONF),

    "YARN_CONF_DIR": str(MASTER_CONF),

    "PYSPARK_PYTHON": sys.executable,

    "PYSPARK_DRIVER_PYTHON": sys.executable,

    "SPARK_LOCAL_IP": MASTER["ip"],

    "PATH": (
        str(DJAVA17 / "bin")
        + ":"
        + SPARK_ENV_V2["PATH"]
    )
})

for key in [

    "PYSPARK_SUBMIT_ARGS",

    "PYSPARK_GATEWAY_PORT",

    "PYSPARK_GATEWAY_SECRET",

    "SPARK_MASTER"

]:

    SPARK_ENV_V2.pop(key, None)

print("Spark JAVA_HOME:", DJAVA17)
print("Hadoop JAVA_HOME:", DJAVA11)
print("Spark home:", DSPARK_HOME)
print("Hadoop configuration:", MASTER_CONF)
print("Python executable:", sys.executable)

print("Separate Java environments: PASS")

# ==================================================
# 4. PREPARE SHARED SPARK LIBRARIES
# ==================================================

print("\n===== 4. SPARK YARN LIBRARY ARCHIVE =====")

SPARK_JAR_ARCHIVE = (
    SPARK_RUNTIME_V2 / "spark-4.0.4-jars.zip"
)

SPARK_JAR_HDFS = (
    "/taxi-system/spark/"
    "spark-4.0.4-jars.zip"
)

spark_jars = sorted(
    (DSPARK_HOME / "jars").glob("*.jar")
)

assert len(spark_jars) > 100

if not SPARK_JAR_ARCHIVE.exists():

    with zipfile.ZipFile(

        SPARK_JAR_ARCHIVE,

        mode="x",

        compression=zipfile.ZIP_STORED

    ) as archive:

        for jar in spark_jars:

            archive.write(
                jar,
                arcname=jar.name
            )

with zipfile.ZipFile(
    SPARK_JAR_ARCHIVE
) as archive:

    assert set(archive.namelist()) == {

        jar.name
        for jar in spark_jars
    }

    assert archive.testzip() is None

archive_sha256 = file_sha256(
    SPARK_JAR_ARCHIVE
)

run_cluster_command(

    "hdfs", "dfs", "-mkdir", "-p",

    "/taxi-system/spark"
)

archive_exists = subprocess.run(

    [

        str(DH_HOME / "bin/hdfs"),

        "dfs", "-test", "-e",

        SPARK_JAR_HDFS
    ],

    env=MASTER_ENV,

    capture_output=True,

    text=True,

    timeout=30
)

if archive_exists.returncode == 1:

    assert not archive_exists.stderr.strip()

    run_cluster_command(

        "hdfs", "dfs", "-put",

        SPARK_JAR_ARCHIVE,

        SPARK_JAR_HDFS,

        timeout=180
    )

    print("Spark archive uploaded.")

elif archive_exists.returncode == 0:

    print("Existing Spark archive found.")

else:

    raise RuntimeError(
        archive_exists.stderr
    )

# Verify archive content, not only file size.

with tempfile.TemporaryDirectory() as directory:

    archive_readback = (
        Path(directory) / "spark-jars.zip"
    )

    run_cluster_command(

        "hdfs", "dfs", "-get",

        SPARK_JAR_HDFS,

        archive_readback,

        timeout=180
    )

    assert file_sha256(
        archive_readback
    ) == archive_sha256

print("Spark JAR count:", len(spark_jars))

print(
    "Archive size MiB:",
    round(
        SPARK_JAR_ARCHIVE.stat().st_size
        / 1024**2,
        2
    )
)

print("Spark library archive SHA256: PASS")

# ==================================================
# 5. DEFINE SPARK YARN CONFIGURATION
# ==================================================

print("\n===== 5. SPARK CONFIGURATION =====")

SPARK_SETTINGS_V2 = {

    "spark.master": "yarn",

    "spark.submit.deployMode": "client",

    "spark.driver.host": MASTER["ip"],

    "spark.driver.bindAddress": MASTER["ip"],

    "spark.driver.port": str(
        MP["spark_driver"]
    ),

    "spark.blockManager.port": "0",

    "spark.driver.blockManager.port": str(
        MP["spark_block_manager"]
    ),

    "spark.driver.memory": "3g",

    "spark.driver.maxResultSize": "512m",

    "spark.executor.instances": "2",

    "spark.executor.cores": "2",

    "spark.executor.memory": "5g",

    "spark.executor.memoryOverhead": "1g",

    "spark.yarn.am.memory": "1g",

    "spark.yarn.am.memoryOverhead": "512m",

    "spark.yarn.am.cores": "1",

    "spark.yarn.appMasterEnv.JAVA_HOME": str(
        DJAVA17
    ),

    "spark.executorEnv.JAVA_HOME": str(
        DJAVA17
    ),

    "spark.executorEnv.PYSPARK_PYTHON":
        sys.executable,

    "spark.pyspark.python":
        sys.executable,

    "spark.dynamicAllocation.enabled": "false",

    "spark.shuffle.service.enabled": "false",

    "spark.yarn.maxAppAttempts": "1",

    "spark.yarn.submit.waitAppCompletion": "true",

    "spark.yarn.archive": (
        HDFS_URI_V2 + SPARK_JAR_HDFS
    ),

    "spark.hadoop.fs.defaultFS":
        HDFS_URI_V2,

    "spark.hadoop.dfs.client.use.datanode.hostname":
        "true",

    "spark.hadoop.dfs.replication": "2",

    "spark.serializer": (
        "org.apache.spark.serializer."
        "KryoSerializer"
    ),

    "spark.default.parallelism": "4",

    "spark.sql.shuffle.partitions": "16",

    "spark.sql.adaptive.enabled": "true",

    "spark.scheduler.minRegisteredResourcesRatio":
        "1.0",

    "spark.scheduler.maxRegisteredResourcesWaitingTime":
        "120s",

    "spark.eventLog.enabled": "true",

    "spark.eventLog.dir": (
        HDFS_URI_V2
        + "/taxi-system/spark-events"
    ),

    "spark.ui.enabled": "true"
}

run_cluster_command(

    "hdfs", "dfs", "-mkdir", "-p",

    "/taxi-system/spark-events"
)

for key, value in SPARK_SETTINGS_V2.items():

    print(f"{key} = {value}")

print("Spark configuration: READY")

# ==================================================
