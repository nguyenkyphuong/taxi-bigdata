
"""Configuration-driven Taxi Big Data infrastructure V2."""

import os
import json
import math
import shutil
import hashlib
import xml.etree.ElementTree as ET

from pathlib import Path
from urllib.parse import urlsplit

import psutil

GiB = 1024**3


def read_json(path):
    return json.loads(
        Path(path).read_text(encoding="utf-8")
    )


def read_xml_properties(path):
    root = ET.parse(path).getroot()
    result = {}

    for prop in root.findall("property"):
        name = prop.findtext("name")
        value = prop.findtext("value")

        if name in result:
            raise ValueError(
                f"Duplicate XML property: {name}"
            )

        result[name] = value

    return result


def read_spark_properties(path):
    result = {}

    for line in Path(path).read_text().splitlines():
        line = line.strip()

        if not line or line.startswith("#"):
            continue

        parts = line.split(None, 1)

        if len(parts) != 2:
            raise ValueError(
                f"Invalid Spark property: {line}"
            )

        key, value = parts

        if key in result:
            raise ValueError(
                f"Duplicate Spark property: {key}"
            )

        result[key] = value

    return result


def sha256_file(path):
    digest = hashlib.sha256()

    with Path(path).open("rb") as stream:
        for chunk in iter(
            lambda: stream.read(8 * 1024**2),
            b""
        ):
            digest.update(chunk)

    return digest.hexdigest()


def config_fingerprint(config):
    encoded = json.dumps(
        config,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False
    ).encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()


def validate_project_config(config):
    if config["policy_version"] != "2.0":
        raise ValueError("Resource Policy V2 required.")

    deployment = config["deployment"]
    hdfs = config["hdfs"]
    yarn = config["yarn"]
    spark = config["spark"]

    checks = [
        deployment["method"] == "MULTI_PROCESS_LOOPBACK",
        deployment["physical_hosts"] == 1,
        deployment["worker_count"] == 3,
        deployment["fallback_to_local_mode"] is False,
        deployment["hard_resource_isolation"] is False,
        hdfs["replication"] == 2,
        hdfs["block_size_bytes"] == 128 * 1024**2,
        hdfs["capacity_source"] == "UNDERLYING_PHYSICAL_DISK",
        hdfs["fallback_on_checksum_mismatch"] is False,
        yarn["worker_count"] == deployment["worker_count"],
        yarn["worker_memory_mb"] == 8192,
        yarn["worker_vcores"] == 2,
        spark["master"] == "yarn",
        spark["deploy_mode"] == "client",
        spark["executor_instances"] == 2,
        spark["executor_cores"] == 2,
        spark["driver_memory_gib"] == 3,
        spark["executor_memory_gib"] == 5,
        spark["executor_overhead_gib"] == 1,
        spark["am_memory_gib"] == 1,
        spark["am_overhead_mb"] == 512,
        spark["am_cores"] == 1,
        config["storage"]["minimum_reserve_gib"] >= 30
    ]

    if not all(checks):
        raise ValueError(
            "Configuration is outside the validated V2 profile."
        )

    return True


def load_project_config(root):
    path = (
        Path(root)
        / "configs/spark/resource_policy.json"
    )

    policy = read_json(path)

    validate_project_config(policy)

    return policy


def detect_resources(disk_path="/content"):
    memory = psutil.virtual_memory()
    disk = shutil.disk_usage(disk_path)

    if hasattr(os, "sched_getaffinity"):
        cores = len(os.sched_getaffinity(0))
    else:
        cores = os.cpu_count() or 1

    return {
        "cpu_cores": cores,
        "ram_total_bytes": memory.total,
        "ram_available_bytes": memory.available,
        "physical_disk_total_bytes": disk.total,
        "physical_disk_free_bytes": disk.free
    }


def estimate_storage_requirement(
    config,
    logical_bytes,
    replication=None,
    staging_bytes=0,
    cache_allowance_bytes=0
):
    if logical_bytes < 0:
        raise ValueError("Negative logical bytes.")

    if staging_bytes < 0 or cache_allowance_bytes < 0:
        raise ValueError("Negative staging/cache bytes.")

    replication = (
        config["hdfs"]["replication"]
        if replication is None
        else replication
    )

    if not 1 <= replication <= config["deployment"]["worker_count"]:
        raise ValueError("Invalid replication factor.")

    payload = logical_bytes * replication

    overhead = math.ceil(
        payload
        * config["storage"]["estimated_overhead_fraction"]
    )

    reserve = int(
        config["storage"]["minimum_reserve_gib"] * GiB
    )

    return {
        "logical_bytes": logical_bytes,
        "replication": replication,
        "replicated_payload_bytes": payload,
        "estimated_overhead_bytes": overhead,
        "staging_bytes": staging_bytes,
        "cache_allowance_bytes": cache_allowance_bytes,
        "minimum_reserve_bytes": reserve,
        "required_free_bytes": (
            payload
            + overhead
            + staging_bytes
            + cache_allowance_bytes
            + reserve
        )
    }


def validate_topology(config, topology):
    if topology["deployment_method"] != config["deployment"]["method"]:
        raise ValueError("Unexpected deployment method.")

    workers = topology["workers"]
    master = topology["master"]

    if len(workers) != config["deployment"]["worker_count"]:
        raise ValueError("Unexpected worker count.")

    if topology["hdfs_replication"] != config["hdfs"]["replication"]:
        raise ValueError("Unexpected HDFS replication.")

    if master["ip"] != config["network"]["master_host"]:
        raise ValueError("Unexpected master address.")

    if {
        w["ip"] for w in workers
    } != set(config["network"]["worker_hosts"]):
        raise ValueError("Unexpected worker addresses.")

    if len({w["worker_id"] for w in workers}) != len(workers):
        raise ValueError("Duplicate worker identity.")

    if len({w["name"] for w in workers}) != len(workers):
        raise ValueError("Duplicate worker name.")

    ports = [
        port
        for node in [master, *workers]
        for port in node["ports"].values()
    ]

    if len(ports) != 39 or len(set(ports)) != 39:
        raise ValueError("Service port inventory is not unique.")

    if not all(
        isinstance(port, int)
        and 1024 <= port <= 65535
        for port in ports
    ):
        raise ValueError("Invalid service port.")

    for worker in workers:
        if worker["yarn_memory_mb"] != config["yarn"]["worker_memory_mb"]:
            raise ValueError("Worker memory mismatch.")

        if worker["yarn_vcores"] != config["yarn"]["worker_vcores"]:
            raise ValueError("Worker vcore mismatch.")

    return True


def resolve_runtime_config(
    config,
    resources,
    dataset_bytes,
    *,
    topology,
    runtime_root,
    spark_settings,
    hive_settings,
    phase="active",
    missing_raw_bytes=0
):
    validate_project_config(config)
    validate_topology(config, topology)

    if phase not in {"fresh", "active"}:
        raise ValueError("Invalid runtime phase.")

    if not 0 <= missing_raw_bytes <= dataset_bytes:
        raise ValueError("Invalid missing raw data size.")

    requirements = config["runtime_requirements"]

    if resources["cpu_cores"] < requirements["minimum_cpu_cores"]:
        raise ValueError("Insufficient CPU cores for V2.")

    if resources["ram_total_bytes"] < (
        requirements["minimum_total_ram_gib"] * GiB
    ):
        raise ValueError("Insufficient total RAM for V2.")

    if phase == "fresh" and resources["ram_available_bytes"] < (
        requirements[
            "minimum_available_ram_gib_before_bootstrap"
        ] * GiB
    ):
        raise ValueError("Insufficient available RAM for bootstrap.")

    yarn = config["yarn"]
    spark = config["spark"]

    yarn_memory_mb = (
        yarn["worker_count"] * yarn["worker_memory_mb"]
    )

    yarn_vcores = (
        yarn["worker_count"] * yarn["worker_vcores"]
    )

    executor_container_mb = (
        spark["executor_memory_gib"]
        + spark["executor_overhead_gib"]
    ) * 1024

    am_container_mb = (
        spark["am_memory_gib"] * 1024
        + spark["am_overhead_mb"]
    )

    requested_memory_mb = (
        executor_container_mb * spark["executor_instances"]
        + am_container_mb
    )

    requested_vcores = (
        spark["executor_instances"] * spark["executor_cores"]
        + spark["am_cores"]
    )

    if requested_memory_mb > yarn_memory_mb:
        raise ValueError("Spark exceeds YARN memory budget.")

    if requested_vcores > yarn_vcores:
        raise ValueError("Spark exceeds YARN vcore budget.")

    if executor_container_mb > yarn["worker_memory_mb"]:
        raise ValueError("Executor cannot fit on a worker.")

    if spark["executor_cores"] > yarn["worker_vcores"]:
        raise ValueError("Executor CPU cannot fit on a worker.")

    # In this validated topology, each executor
    # occupies both vcores of its assigned worker.
    required_workers = (
        spark["executor_instances"] + 1
    )

    if required_workers > yarn["worker_count"]:
        raise ValueError("Insufficient worker placement capacity.")

    storage_plan = estimate_storage_requirement(
        config,
        logical_bytes=missing_raw_bytes,
        cache_allowance_bytes=missing_raw_bytes
    )

    if resources["physical_disk_free_bytes"] < (
        storage_plan["required_free_bytes"]
    ):
        raise ValueError("Insufficient physical disk capacity.")

    master = topology["master"]

    hdfs_uri = (
        f"hdfs://{master['ip']}:"
        f"{master['ports']['namenode_rpc']}"
    )

    parsed = urlsplit(hdfs_uri)

    if parsed.scheme != "hdfs" or parsed.port is None:
        raise ValueError("Invalid resolved HDFS URI.")

    executor_cores = (
        spark["executor_instances"] * spark["executor_cores"]
    )

    research_shuffle_partitions = max(
        executor_cores * spark["shuffle_cpu_multiplier"],
        math.ceil(
            dataset_bytes / spark["input_partition_bytes"]
        )
    )

    settings = dict(spark_settings)

    settings.update({
        "spark.master": "yarn",
        "spark.submit.deployMode": "client",
        "spark.driver.memory": f"{spark['driver_memory_gib']}g",
        "spark.executor.instances": str(spark["executor_instances"]),
        "spark.executor.cores": str(spark["executor_cores"]),
        "spark.executor.memory": f"{spark['executor_memory_gib']}g",
        "spark.executor.memoryOverhead": f"{spark['executor_overhead_gib']}g",
        "spark.yarn.am.memory": f"{spark['am_memory_gib']}g",
        "spark.yarn.am.memoryOverhead": f"{spark['am_overhead_mb']}m",
        "spark.yarn.am.cores": str(spark["am_cores"]),
        "spark.default.parallelism": str(executor_cores),
        "spark.sql.shuffle.partitions": str(
            research_shuffle_partitions
        ),
        "spark.sql.adaptive.enabled": "true",
        "spark.dynamicAllocation.enabled": "false",
        "spark.hadoop.fs.defaultFS": hdfs_uri,
        "spark.hadoop.dfs.replication": str(
            config["hdfs"]["replication"]
        ),
        "spark.driver.host": master["ip"],
        "spark.driver.bindAddress": master["ip"],
        "spark.driver.port": str(
            master["ports"]["spark_driver"]
        ),
        "spark.driver.blockManager.port": str(
            master["ports"]["spark_block_manager"]
        ),
        "spark.blockManager.port": "0",
        "spark.eventLog.dir": (
            hdfs_uri + "/taxi-system/spark-events"
        ),
        "spark.yarn.archive": (
            hdfs_uri
            + "/taxi-system/spark/spark-4.0.4-jars.zip"
        )
    })

    metastore_path = (
        Path(runtime_root)
        / "hive/metastore_db"
    )

    warehouse = (
        hdfs_uri + config["hdfs"]["warehouse_path"]
    )

    # Keep Hive-only options, then update all Spark options
    # from the same resolved configuration.
    resolved_hive = dict(hive_settings)
    resolved_hive.update(settings)

    resolved_hive.update({
        "spark.sql.catalogImplementation": "hive",
        "spark.sql.warehouse.dir": warehouse,
        "spark.hadoop.javax.jdo.option.ConnectionURL": (
            "jdbc:derby:;databaseName="
            + str(metastore_path)
            + ";create=true"
        ),
        "spark.hadoop.hive.exec.local.scratchdir": str(
            Path(runtime_root) / "hive/scratch"
        )
    })

    effective = {
        "deployment_method": config["deployment"]["method"],
        "physical_hosts": 1,
        "worker_count": yarn["worker_count"],
        "worker_memory_mb": yarn["worker_memory_mb"],
        "worker_vcores": yarn["worker_vcores"],
        "yarn_memory_mb": yarn_memory_mb,
        "yarn_vcores": yarn_vcores,
        "hdfs_uri": hdfs_uri,
        "hdfs_replication": config["hdfs"]["replication"],
        "hdfs_block_size_bytes": config["hdfs"]["block_size_bytes"],
        "spark_master": "yarn",
        "spark_driver_memory_gib": spark["driver_memory_gib"],
        "spark_executor_instances": spark["executor_instances"],
        "spark_executor_cores": spark["executor_cores"],
        "spark_executor_memory_gib": spark["executor_memory_gib"],
        "spark_application_memory_mb": requested_memory_mb,
        "spark_application_vcores": requested_vcores,
        "spark_shuffle_partitions": research_shuffle_partitions,
        "spark_default_parallelism": executor_cores,
        "hive_warehouse": warehouse,
        "hive_metastore_path": str(metastore_path)
    }

    policy_hash = config_fingerprint(config)

    # Exclude fluctuating RAM/disk observations and
    # diagnostic port-allocation evidence from the
    # configuration fingerprint.
    semantic_topology = {
        "master": topology["master"],
        "workers": topology["workers"],
        "hdfs_replication": topology["hdfs_replication"]
    }

    configuration_hash = config_fingerprint({
        "policy_fingerprint": policy_hash,
        "topology": semantic_topology,
        "effective_settings": effective,
        "spark_settings": settings,
        "hive_settings": resolved_hive
    })

    return {
        "schema_version": "2.0",
        "policy_fingerprint": policy_hash,
        "configuration_fingerprint": configuration_hash,
        "effective_settings": effective,
        "spark_settings": settings,
        "hive_settings": resolved_hive,
        "storage_plan": storage_plan,
        "resources": dict(resources),
        "configuration_applied_to_live_cluster": False
    }


def protected_file_sha256(path):
    """Hash official notebook cell contents; hash all other files byte-for-byte."""
    import hashlib
    import json
    from pathlib import Path
    path = Path(path)
    if path.name != "00_bootstrap_environment.ipynb" or path.parent.name != "notebooks":
        return sha256_file(path)
    document = json.loads(path.read_text(encoding="utf-8"))
    cells = []
    for cell in document["cells"]:
        source = cell["source"]
        if isinstance(source, list):
            source = "".join(source)
        if not isinstance(source, str):
            raise ValueError("Invalid notebook cell source")
        cells.append({"cell_type": cell["cell_type"], "source": source})
    return hashlib.sha256(json.dumps(cells, ensure_ascii=False, sort_keys=True,
        separators=(",", ":")).encode("utf-8")).hexdigest()
