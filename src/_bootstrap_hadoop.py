# CELL 2B.2 — MULTI-WORKER HADOOP & YARN INITIALIZATION

import os
import re
import sys
import json
import time
import uuid
import socket
import shutil
import hashlib
import tempfile
import subprocess
import urllib.request
import xml.etree.ElementTree as ET

from pathlib import Path

import psutil

d2b2_start = time.perf_counter()

assert DISTRIBUTED_SOFTWARE_RESULT["status"] == "PASS"
assert DISTRIBUTED_NETWORK_RESULT["status"] == "PASS"

GiB = 1024**3

# ==================================================
# 1. RESOLVE DEPLOYMENT TOPOLOGY
# ==================================================

print("===== 1. RESOLVED CLUSTER TOPOLOGY =====")

TOPOLOGY = DISTRIBUTED_NETWORK_RESULT["cluster_network"]

MASTER = TOPOLOGY["master"]
WORKERS = TOPOLOGY["workers"]

MP = MASTER["ports"]

DH_HOME = Path(DISTRIBUTED_SOFTWARE_RESULT["hadoop_home"])

DJAVA11 = Path(DISTRIBUTED_SOFTWARE_RESULT["java11_home"])

DR_ROOT = Path(DISTRIBUTED_SOFTWARE_RESULT["runtime_root"])

MASTER_ROOT = DR_ROOT / "master"
MASTER_CONF = MASTER_ROOT / "conf"

HDFS_URI_V2 = (
    f"hdfs://{MASTER['ip']}:{MP['namenode_rpc']}"
)

NN_HTTP = (
    f"http://{MASTER['ip']}:{MP['namenode_http']}"
)

RM_HTTP = (
    f"http://{MASTER['ip']}:{MP['resource_manager_http']}"
)

assert len(WORKERS) == 3

assert DR_ROOT.resolve() == Path(
    "/content/taxi_distributed_runtime"
)

assert DR_ROOT.is_relative_to(Path("/content"))

print("HDFS URI:", HDFS_URI_V2)
print("NameNode HTTP:", NN_HTTP)
print("ResourceManager HTTP:", RM_HTTP)
print("Worker count:", len(WORKERS))
print("Replication factor:", TOPOLOGY["hdfs_replication"])

# ==================================================
# 2. PROJECT PROTECTION
# ==================================================

print("\n===== 2. PROJECT PROTECTION =====")

for relative_path, expected_hash in (
    DISTRIBUTED_PREFLIGHT_RESULT["protected_hashes"].items()
):
    assert protected_file_sha256(
        ROOT / relative_path
    ) == expected_hash

print("Protected persistent files: PASS")

# ==================================================
# 3. FRESH RUNTIME SAFETY
# ==================================================

print("\n===== 3. RUNTIME SAFETY =====")

DAEMON_CLASSES = {
    "NameNode",
    "DataNode",
    "SecondaryNameNode",
    "ResourceManager",
    "NodeManager",
    "JobHistoryServer"
}

existing_daemons = []

for process in psutil.process_iter(["pid", "cmdline"]):

    try:

        arguments = process.info["cmdline"] or []

        for argument in arguments:

            if (
                argument.startswith("org.apache.hadoop.")
                and argument.split(".")[-1] in DAEMON_CLASSES
            ):

                existing_daemons.append({
                    "pid": process.pid,
                    "class": argument
                })

    except (
        psutil.NoSuchProcess,
        psutil.AccessDenied
    ):
        continue

assert not existing_daemons, (
    "Existing Hadoop daemons detected:",
    existing_daemons
)

namenode_directory = MASTER_ROOT / "namenode"

if namenode_directory.exists():

    assert not any(namenode_directory.iterdir()), (
        "NameNode storage is not empty. "
        "Do not format again."
    )

for worker in WORKERS:

    data_directory = (
        Path(worker["runtime_directory"])
        / "datanode"
    )

    if data_directory.exists():

        assert not any(data_directory.iterdir()), (
            "Existing DataNode storage detected:",
            data_directory
        )

assert psutil.virtual_memory().available / GiB >= 36

print("Existing Hadoop daemons: NONE")
print("Existing cluster metadata: NONE")
print("Available RAM: PASS")

# ==================================================
# 4. RECHECK RESOLVED PORTS
# ==================================================

print("\n===== 4. SERVICE PORT RECHECK =====")

port_reservations = []

try:

    for node in [MASTER, *WORKERS]:

        for service, port in node["ports"].items():

            listener = socket.socket(
                socket.AF_INET,
                socket.SOCK_STREAM
            )

            port_reservations.append(listener)

            try:

                listener.bind(("0.0.0.0", port))

            except OSError as error:

                raise RuntimeError(
                    f"Port no longer available: "
                    f"{service}={port}"
                ) from error

    assert len(port_reservations) == 39

finally:

    for listener in port_reservations:
        listener.close()

print("Resolved service ports: 39/39 PASS")

# ==================================================
# 5. CONFIGURATION UTILITIES
# ==================================================

def write_xml(path, properties):

    root_element = ET.Element("configuration")

    for key, value in sorted(properties.items()):

        prop = ET.SubElement(
            root_element,
            "property"
        )

        ET.SubElement(prop, "name").text = str(key)

        ET.SubElement(prop, "value").text = str(value)

    tree = ET.ElementTree(root_element)

    ET.indent(tree, space="  ")

    path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    tree.write(
        path,
        encoding="utf-8",
        xml_declaration=True
    )

    # Validate XML after writing.
    ET.parse(path)


def copy_default_configuration(destination):

    source = DH_HOME / "etc/hadoop"

    destination.mkdir(
        parents=True,
        exist_ok=True
    )

    for path in source.iterdir():

        if path.is_file():

            shutil.copy2(
                path,
                destination / path.name
            )


def address(ip, port):

    return f"{ip}:{port}"


def local_uri(path):

    return Path(path).resolve().as_uri()


# ==================================================
# 6. DEFINE COMMON HADOOP CONFIGURATION
# ==================================================

print("\n===== 5. COMMON CLUSTER CONFIGURATION =====")

COMMON_CORE = {

    "fs.defaultFS": HDFS_URI_V2,

    "hadoop.security.authentication": "simple",

    "hadoop.security.authorization": "false",

    "io.file.buffer.size": 131072
}

COMMON_HDFS = {

    "dfs.replication": 2,

    "dfs.blocksize": 134217728,

    "dfs.namenode.rpc-address": address(
        MASTER["ip"],
        MP["namenode_rpc"]
    ),

    "dfs.namenode.rpc-bind-host": MASTER["ip"],

    "dfs.namenode.http-address": address(
        MASTER["ip"],
        MP["namenode_http"]
    ),

    "dfs.namenode.http-bind-host": MASTER["ip"],

    "dfs.namenode.secondary.http-address": address(
        MASTER["ip"],
        MP["secondary_namenode_http"]
    ),

    "dfs.namenode.name.dir": local_uri(
        MASTER_ROOT / "namenode"
    ),

    "dfs.namenode.checkpoint.dir": local_uri(
        MASTER_ROOT / "checkpoint"
    ),

    # Use DataNode-advertised endpoints for transfers.

    "dfs.client.use.datanode.hostname": "true",

    "dfs.datanode.use.datanode.hostname": "true",

    "dfs.webhdfs.enabled": "true"
}

COMMON_YARN = {

    "yarn.resourcemanager.hostname": MASTER["ip"],

    "yarn.resourcemanager.bind-host": MASTER["ip"],

    "yarn.resourcemanager.address": address(
        MASTER["ip"],
        MP["resource_manager_client"]
    ),

    "yarn.resourcemanager.scheduler.address": address(
        MASTER["ip"],
        MP["resource_manager_scheduler"]
    ),

    "yarn.resourcemanager.resource-tracker.address": address(
        MASTER["ip"],
        MP["resource_manager_tracker"]
    ),

    "yarn.resourcemanager.admin.address": address(
        MASTER["ip"],
        MP["resource_manager_admin"]
    ),

    "yarn.resourcemanager.webapp.address": address(
        MASTER["ip"],
        MP["resource_manager_http"]
    ),

    "yarn.scheduler.minimum-allocation-mb": 512,

    "yarn.scheduler.maximum-allocation-mb": 8192,

    "yarn.scheduler.minimum-allocation-vcores": 1,

    "yarn.scheduler.maximum-allocation-vcores": 2,

    "yarn.resourcemanager.scheduler.class": (
        "org.apache.hadoop.yarn.server.resourcemanager."
        "scheduler.capacity.CapacityScheduler"
    ),

    "yarn.nodemanager.aux-services": "mapreduce_shuffle",

    "yarn.nodemanager.aux-services.mapreduce_shuffle.class": (
        "org.apache.hadoop.mapred.ShuffleHandler"
    ),

    "yarn.nodemanager.pmem-check-enabled": "true",

    "yarn.nodemanager.vmem-check-enabled": "false",

    "yarn.nodemanager.recovery.enabled": "false",

    "yarn.log-aggregation-enable": "true",

    "yarn.nodemanager.remote-app-log-dir": (
        "/taxi-system/yarn-logs"
    ),

    "yarn.nodemanager.env-whitelist": (
        "JAVA_HOME,HADOOP_COMMON_HOME,"
        "HADOOP_HDFS_HOME,HADOOP_CONF_DIR,"
        "CLASSPATH_PREPEND_DISTCACHE,"
        "HADOOP_YARN_HOME,HADOOP_HOME,"
        "PATH,LANG,TZ,HADOOP_MAPRED_HOME"
    )
}

COMMON_MAPRED = {

    "mapreduce.framework.name": "yarn",

    "mapreduce.application.classpath": (
        "$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/*,"
        "$HADOOP_MAPRED_HOME/share/hadoop/mapreduce/lib/*"
    ),

    "mapreduce.jobhistory.address": address(
        MASTER["ip"],
        MP["job_history_rpc"]
    ),

    "mapreduce.jobhistory.webapp.address": address(
        MASTER["ip"],
        MP["job_history_http"]
    ),

    "mapreduce.jobhistory.bind-host": MASTER["ip"],

    "mapreduce.jobhistory.intermediate-done-dir": (
        "/taxi-system/mr-history/tmp"
    ),

    "mapreduce.jobhistory.done-dir": (
        "/taxi-system/mr-history/done"
    ),

    "yarn.app.mapreduce.am.resource.mb": 1024,

    "yarn.app.mapreduce.am.resource.cpu-vcores": 1,

    "yarn.app.mapreduce.am.command-opts": "-Xmx768m",

    "mapreduce.map.memory.mb": 1024,

    "mapreduce.map.cpu.vcores": 1,

    "mapreduce.map.java.opts": "-Xmx512m",

    "mapreduce.reduce.memory.mb": 2048,

    "mapreduce.reduce.cpu.vcores": 1,

    "mapreduce.reduce.java.opts": "-Xmx1024m",

    "mapreduce.map.speculative": "false",

    "mapreduce.reduce.speculative": "false"
}

CAPACITY_SCHEDULER = {

    "yarn.scheduler.capacity.root.queues": "default",

    "yarn.scheduler.capacity.root.default.capacity": 100,

    "yarn.scheduler.capacity.root.default.maximum-capacity": 100,

    "yarn.scheduler.capacity.root.default.state": "RUNNING",

    "yarn.scheduler.capacity.maximum-am-resource-percent": 0.5,

    "yarn.scheduler.capacity.resource-calculator": (
        "org.apache.hadoop.yarn.util.resource."
        "DominantResourceCalculator"
    )
}

print("Common HDFS configuration: READY")
print("Common YARN configuration: READY")
print("Common MapReduce configuration: READY")

# ==================================================
# 7. GENERATE MASTER CONFIGURATION
# ==================================================

print("\n===== 6. MASTER CONFIGURATION =====")

copy_default_configuration(MASTER_CONF)

master_core = {

    **COMMON_CORE,

    "hadoop.tmp.dir": str(
        MASTER_ROOT / "tmp"
    )
}

master_hdfs = dict(COMMON_HDFS)

master_yarn = dict(COMMON_YARN)

master_mapred = dict(COMMON_MAPRED)

write_xml(
    MASTER_CONF / "core-site.xml",
    master_core
)

write_xml(
    MASTER_CONF / "hdfs-site.xml",
    master_hdfs
)

write_xml(
    MASTER_CONF / "yarn-site.xml",
    master_yarn
)

write_xml(
    MASTER_CONF / "mapred-site.xml",
    master_mapred
)

write_xml(
    MASTER_CONF / "capacity-scheduler.xml",
    CAPACITY_SCHEDULER
)

for dirname in [
    "namenode",
    "checkpoint",
    "tmp",
    "logs",
    "pids"
]:

    (MASTER_ROOT / dirname).mkdir(
        parents=True,
        exist_ok=True
    )

print("Master configuration directory:", MASTER_CONF)

print("Master XML configuration: PASS")

# ==================================================
# 8. GENERATE SEPARATE WORKER CONFIGURATIONS
# ==================================================

print("\n===== 7. WORKER CONFIGURATIONS =====")

WORKER_CONFIGS = []

for worker in WORKERS:

    worker_root = Path(
        worker["runtime_directory"]
    )

    worker_conf = worker_root / "conf"

    ip = worker["ip"]
    ports = worker["ports"]

    copy_default_configuration(worker_conf)

    worker_core = {

        **COMMON_CORE,

        "hadoop.tmp.dir": str(
            worker_root / "tmp"
        )
    }

    worker_hdfs = {

        **COMMON_HDFS,

        "dfs.datanode.hostname": ip,

        "dfs.datanode.address": address(
            ip,
            ports["datanode_transfer"]
        ),

        "dfs.datanode.ipc.address": address(
            ip,
            ports["datanode_ipc"]
        ),

        "dfs.datanode.http.address": address(
            ip,
            ports["datanode_http"]
        ),

        "dfs.datanode.https.address": address(
            ip,
            ports["datanode_https"]
        ),

        "dfs.datanode.data.dir": local_uri(
            worker_root / "datanode"
        )
    }

    worker_yarn = {

        **COMMON_YARN,

        "yarn.nodemanager.hostname": ip,

        "yarn.nodemanager.bind-host": ip,

        "yarn.nodemanager.address": address(
            ip,
            ports["nodemanager_rpc"]
        ),

        "yarn.nodemanager.localizer.address": address(
            ip,
            ports["nodemanager_localizer"]
        ),

        "yarn.nodemanager.webapp.address": address(
            ip,
            ports["nodemanager_http"]
        ),

        "yarn.nodemanager.collector-service.address": address(
            ip,
            ports["nodemanager_collector"]
        ),

        "yarn.nodemanager.resource.memory-mb": (
            worker["yarn_memory_mb"]
        ),

        "yarn.nodemanager.resource.cpu-vcores": (
            worker["yarn_vcores"]
        ),

        "yarn.nodemanager.resource.detect-hardware-capabilities": (
            "false"
        ),

        "yarn.nodemanager.local-dirs": str(
            worker_root / "yarn-local"
        ),

        "yarn.nodemanager.log-dirs": str(
            worker_root / "yarn-logs"
        ),

        "mapreduce.shuffle.port": (
            ports["mapreduce_shuffle"]
        )
    }

    worker_mapred = {

        **COMMON_MAPRED,

        "mapreduce.shuffle.port": (
            ports["mapreduce_shuffle"]
        )
    }

    write_xml(
        worker_conf / "core-site.xml",
        worker_core
    )

    write_xml(
        worker_conf / "hdfs-site.xml",
        worker_hdfs
    )

    write_xml(
        worker_conf / "yarn-site.xml",
        worker_yarn
    )

    write_xml(
        worker_conf / "mapred-site.xml",
        worker_mapred
    )

    write_xml(
        worker_conf / "capacity-scheduler.xml",
        CAPACITY_SCHEDULER
    )

    for dirname in [
        "datanode",
        "tmp",
        "yarn-local",
        "yarn-logs",
        "logs",
        "pids"
    ]:

        (worker_root / dirname).mkdir(
            parents=True,
            exist_ok=True
        )

    WORKER_CONFIGS.append({

        "worker_id": worker["worker_id"],

        "name": worker["name"],

        "ip": ip,

        "root": worker_root,

        "conf": worker_conf,

        "ports": ports
    })

    print(

        f"{worker['name']}: "

        f"{ip} | "

        f"{worker['yarn_memory_mb']} MB | "

        f"{worker['yarn_vcores']} vcores | "

        "CONFIGURED"
    )

print("Worker configurations: 3/3 PASS")

# ==================================================
# 9. BUILD JAVA & HADOOP ENVIRONMENTS
# ==================================================

def build_daemon_environment(
    runtime_root,
    conf_dir
):

    environment = os.environ.copy()

    for key in [
        "HADOOP_OPTS",
        "HADOOP_CLIENT_OPTS",
        "HADOOP_NAMENODE_OPTS",
        "HADOOP_DATANODE_OPTS",
        "YARN_NODEMANAGER_OPTS",
        "YARN_RESOURCEMANAGER_OPTS",
        "JAVA_TOOL_OPTIONS",
        "_JAVA_OPTIONS",
        "JDK_JAVA_OPTIONS"
    ]:

        environment.pop(key, None)

    environment.update({

        "JAVA_HOME": str(DJAVA11),

        "HADOOP_HOME": str(DH_HOME),

        "HADOOP_COMMON_HOME": str(DH_HOME),

        "HADOOP_HDFS_HOME": str(DH_HOME),

        "HADOOP_YARN_HOME": str(DH_HOME),

        "HADOOP_MAPRED_HOME": str(DH_HOME),

        "HADOOP_CONF_DIR": str(conf_dir),

        "YARN_CONF_DIR": str(conf_dir),

        "HADOOP_LOG_DIR": str(
            runtime_root / "logs"
        ),

        "YARN_LOG_DIR": str(
            runtime_root / "logs"
        ),

        "HADOOP_PID_DIR": str(
            runtime_root / "pids"
        ),

        "YARN_PID_DIR": str(
            runtime_root / "pids"
        ),

        "HADOOP_HEAPSIZE_MAX": "1024m",

        "HDFS_NAMENODE_OPTS": "-Xmx1024m",

        "HDFS_DATANODE_OPTS": "-Xmx512m",

        "HDFS_SECONDARYNAMENODE_OPTS": "-Xmx512m",

        "YARN_RESOURCEMANAGER_HEAPSIZE": "1024",

        "YARN_NODEMANAGER_HEAPSIZE": "1024",

        "MAPRED_HISTORYSERVER_HEAPSIZE": "512",

        "PATH": (
            str(DJAVA11 / "bin")
            + ":"
            + str(DH_HOME / "bin")
            + ":"
            + environment.get("PATH", "")
        )
    })

    return environment


MASTER_ENV = build_daemon_environment(
    MASTER_ROOT,
    MASTER_CONF
)

for worker in WORKER_CONFIGS:

    worker["env"] = build_daemon_environment(
        worker["root"],
        worker["conf"]
    )

# ==================================================
# 10. COMMAND & PROCESS MANAGEMENT
# ==================================================

DISTRIBUTED_PROCESSES = {}

DISTRIBUTED_LOGS = {}


def run_cluster_command(
    program,
    *arguments,
    timeout=120,
    env=None
):

    command = [

        str(DH_HOME / "bin" / program),

        *map(str, arguments)
    ]

    result = subprocess.run(

        command,

        env=env or MASTER_ENV,

        capture_output=True,

        text=True,

        timeout=timeout
    )

    if result.returncode != 0:

        raise RuntimeError(

            f"Command failed: {command}\n"

            f"{result.stdout}\n"

            f"{result.stderr}"
        )

    return result.stdout.strip()


def start_cluster_process(
    name,
    program,
    subcommand,
    runtime_root,
    environment
):

    assert name not in DISTRIBUTED_PROCESSES

    log_path = (
        runtime_root / "logs" / f"{name}.log"
    )

    with log_path.open("ab") as logfile:

        process = subprocess.Popen(

            [

                str(DH_HOME / "bin" / program),

                subcommand
            ],

            env=environment,

            stdout=logfile,

            stderr=subprocess.STDOUT,

            start_new_session=True
        )

    DISTRIBUTED_PROCESSES[name] = process

    DISTRIBUTED_LOGS[name] = log_path

    print(

        f"{name}: STARTED | PID {process.pid}",

        flush=True
    )

    return process


def verify_processes_alive():

    for name, process in DISTRIBUTED_PROCESSES.items():

        if process.poll() is not None:

            log = DISTRIBUTED_LOGS[name]

            tail = log.read_text(
                errors="replace"
            ).splitlines()[-40:]

            raise RuntimeError(

                f"{name} terminated unexpectedly.\n"

                + "\n".join(tail)
            )


def wait_until(
    description,
    predicate,
    timeout=120,
    interval=2
):

    deadline = time.monotonic() + timeout

    last_error = None

    while time.monotonic() < deadline:

        verify_processes_alive()

        try:

            result = predicate()

            if result:

                print(f"{description}: PASS")

                return result

        except Exception as error:

            last_error = str(error)

        time.sleep(interval)

    raise RuntimeError(

        f"{description}: TIMEOUT\n"

        f"Last error: {last_error}"
    )


def socket_ready(ip, port):

    with socket.create_connection(
        (ip, port),
        timeout=2
    ):
        return True


# Explicitly disable HTTP proxies for local APIs.

local_http_opener = urllib.request.build_opener(

    urllib.request.ProxyHandler({})
)


def get_local_json(url):

    with local_http_opener.open(
        url,
        timeout=5
    ) as response:

        return json.loads(response.read())


def get_live_datanodes():

    data = get_local_json(

        NN_HTTP

        + "/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo"
    )

    return json.loads(

        data["beans"][0]["LiveNodes"]
    )


def get_running_nodemanagers():

    data = get_local_json(

        RM_HTTP + "/ws/v1/cluster/nodes"
    )

    nodes = (

        (data.get("nodes") or {}).get("node") or []
    )

    return [

        node

        for node in nodes

        if node["state"] == "RUNNING"
    ]


def stop_owned_processes():

    # Stop only processes started by this cell.

    for name, process in reversed(
        list(DISTRIBUTED_PROCESSES.items())
    ):

        if process.poll() is not None:
            continue

        try:

            owner = psutil.Process(process.pid)

            children = owner.children(recursive=True)

            for child in reversed(children):

                try:
                    child.terminate()
                except psutil.NoSuchProcess:
                    pass

            process.terminate()

            try:
                process.wait(timeout=10)

            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)

            _, alive = psutil.wait_procs(
                children,
                timeout=5
            )

            for child in alive:

                try:
                    child.kill()
                except psutil.NoSuchProcess:
                    pass

        except psutil.NoSuchProcess:
            pass

        print(f"{name}: STOPPED")


# ==================================================
# 11. INITIALIZE THE NEW NAMENODE
# ==================================================

print("\n===== 8. NAMENODE INITIALIZATION =====")

assert not any(namenode_directory.iterdir())

for worker in WORKER_CONFIGS:

    assert not any(
        (worker["root"] / "datanode").iterdir()
    )

CLUSTER_ID_V2 = (
    "CID-taxi-" + uuid.uuid4().hex
)

format_output = run_cluster_command(

    "hdfs",

    "namenode",

    "-format",

    "-clusterid",

    CLUSTER_ID_V2,

    "-nonInteractive",

    timeout=120
)

assert (
    namenode_directory / "current/VERSION"
).is_file()

print("Cluster ID:", CLUSTER_ID_V2)
print("Fresh NameNode initialization: PASS")
print("Previous HDFS storage modified: NO")

# ==================================================
# 12. START HDFS & YARN
# ==================================================

try:

    print("\n===== 9. HDFS SERVICE STARTUP =====")

    start_cluster_process(

        "namenode",

        "hdfs",

        "namenode",

        MASTER_ROOT,

        MASTER_ENV
    )

    wait_until(

        "NameNode RPC",

        lambda: socket_ready(

            MASTER["ip"],

            MP["namenode_rpc"]
        )
    )

    for worker in WORKER_CONFIGS:

        start_cluster_process(

            f"datanode{worker['worker_id']}",

            "hdfs",

            "datanode",

            worker["root"],

            worker["env"]
        )

    live_datanodes = wait_until(

        "Three live DataNodes",

        lambda: (

            nodes if len(
                nodes := get_live_datanodes()
            ) == 3 else None
        ),

        timeout=180
    )

    print("\nLive DataNode endpoints:")

    for endpoint, details in live_datanodes.items():

        print(

            endpoint,

            "| xferaddr:",

            details.get("xferaddr"),

            "| capacity:",

            details.get("capacity")
        )

    # Verify unique advertised transfer ports.

    datanode_transfer_ports = set()

    for endpoint, details in live_datanodes.items():

        transfer_address = details.get(
            "xferaddr",
            endpoint
        )

        datanode_transfer_ports.add(

            int(transfer_address.rsplit(":", 1)[-1])
        )

    expected_transfer_ports = {

        worker["ports"]["datanode_transfer"]

        for worker in WORKER_CONFIGS
    }

    assert datanode_transfer_ports == (
        expected_transfer_ports
    )

    # Check DataNode storage identities.

    datanode_uuids = []

    for worker in WORKER_CONFIGS:

        version_path = (

            worker["root"]

            / "datanode/current/VERSION"
        )

        properties = {}

        for line in version_path.read_text().splitlines():

            if "=" in line:

                key, value = line.split("=", 1)

                properties[key] = value

        assert properties["clusterID"] == CLUSTER_ID_V2

        datanode_uuids.append(
            properties["datanodeUuid"]
        )

    assert len(set(datanode_uuids)) == 3

    print("DataNode transfer ports: 3/3 UNIQUE")

    print("DataNode UUIDs: 3/3 UNIQUE")

    print("HDFS cluster ID consistency: PASS")

    # Wait for NameNode safe mode to end.

    wait_until(

        "HDFS safe mode OFF",

        lambda: "OFF" in run_cluster_command(

            "hdfs",

            "dfsadmin",

            "-safemode",

            "get",

            timeout=30
        ),

        timeout=180
    )

    start_cluster_process(

        "secondary_namenode",

        "hdfs",

        "secondarynamenode",

        MASTER_ROOT,

        MASTER_ENV
    )

    wait_until(

        "SecondaryNameNode HTTP",

        lambda: socket_ready(

            MASTER["ip"],

            MP["secondary_namenode_http"]
        )
    )

    # ----------------------------------------------
    # Start ResourceManager.
    # ----------------------------------------------

    print("\n===== 10. YARN SERVICE STARTUP =====")

    start_cluster_process(

        "resource_manager",

        "yarn",

        "resourcemanager",

        MASTER_ROOT,

        MASTER_ENV
    )

    wait_until(

        "ResourceManager API",

        lambda: get_local_json(

            RM_HTTP + "/ws/v1/cluster/info"

        ).get("clusterInfo")
    )

    # ----------------------------------------------
    # Start separate NodeManagers.
    # ----------------------------------------------

    for worker in WORKER_CONFIGS:

        start_cluster_process(

            f"nodemanager{worker['worker_id']}",

            "yarn",

            "nodemanager",

            worker["root"],

            worker["env"]
        )

    running_nodes = wait_until(

        "Three running NodeManagers",

        lambda: (

            nodes if len(
                nodes := get_running_nodemanagers()
            ) == 3 else None
        ),

        timeout=180
    )

    expected_nm_ids = {

        address(

            worker["ip"],

            worker["ports"]["nodemanager_rpc"]
        )

        for worker in WORKER_CONFIGS
    }

    actual_nm_ids = {

        node["id"]

        for node in running_nodes
    }

    print("\nRegistered YARN nodes:")

    for node in running_nodes:

        print(

            node["id"],

            "| state:", node["state"],

            "| available memory:",

            node.get("availMemoryMB"),

            "| available vcores:",

            node.get("availableVirtualCores")
        )

    assert actual_nm_ids == expected_nm_ids, (

        "Unexpected NodeManager identities:",

        actual_nm_ids,

        expected_nm_ids
    )

    print("NodeManager identities: 3/3 UNIQUE")

    # ----------------------------------------------
    # Verify aggregate YARN resources.
    # ----------------------------------------------

    yarn_metrics = get_local_json(

        RM_HTTP + "/ws/v1/cluster/metrics"

    )["clusterMetrics"]

    total_yarn_memory = int(
        yarn_metrics["totalMB"]
    )

    total_yarn_vcores = int(
        yarn_metrics["totalVirtualCores"]
    )

    assert total_yarn_memory == 24576

    assert total_yarn_vcores == 6

    print("YARN total memory MB:", total_yarn_memory)

    print("YARN total vcores:", total_yarn_vcores)

    print("YARN resource registration: PASS")

    # ----------------------------------------------
    # Prepare system directories.
    # ----------------------------------------------

    run_cluster_command(

        "hdfs",

        "dfs",

        "-mkdir",

        "-p",

        "/taxi-system/mr-history/tmp",

        "/taxi-system/mr-history/done",

        "/taxi-system/yarn-logs",

        "/taxi-bigdata/smoke_tests"
    )

    run_cluster_command(

        "hdfs",

        "dfs",

        "-chmod",

        "1777",

        "/taxi-system/mr-history/tmp",

        "/taxi-system/yarn-logs"
    )

    # ----------------------------------------------
    # Start JobHistoryServer.
    # ----------------------------------------------

    print("\n===== 11. JOB HISTORY SERVER =====")

    start_cluster_process(

        "job_history_server",

        "mapred",

        "historyserver",

        MASTER_ROOT,

        MASTER_ENV
    )

    wait_until(

        "JobHistoryServer HTTP",

        lambda: socket_ready(

            MASTER["ip"],

            MP["job_history_http"]
        )
    )

    assert len(DISTRIBUTED_PROCESSES) == 10

    verify_processes_alive()

    print("Hadoop daemon processes: 10/10 RUNNING")

    # ==============================================
    # 13. SMALL HDFS READ/WRITE TEST
    # ==============================================

    print("\n===== 12. HDFS REPLICATION SMOKE TEST =====")

    SMOKE_ID_V2 = (

        "distributed_smoke_"

        + uuid.uuid4().hex[:12]
    )

    SMOKE_ROOT_V2 = (

        "/taxi-bigdata/smoke_tests/"

        + SMOKE_ID_V2
    )

    SMOKE_FILE_V2 = (

        SMOKE_ROOT_V2 + "/records.txt"
    )

    run_cluster_command(

        "hdfs",

        "dfs",

        "-mkdir",

        "-p",

        SMOKE_ROOT_V2
    )

    with tempfile.TemporaryDirectory(

        prefix="taxi_distributed_smoke_"

    ) as temporary_directory:

        source_path = (

            Path(temporary_directory)

            / "records.txt"
        )

        source_path.write_bytes(

            b"yellow green uber\n" * 1000
        )

        expected_sha256 = file_sha256(
            source_path
        )

        run_cluster_command(

            "hdfs",

            "dfs",

            "-put",

            source_path,

            SMOKE_FILE_V2
        )

        # Check the requested replication factor.

        replication = run_cluster_command(

            "hdfs",

            "dfs",

            "-stat",

            "%r",

            SMOKE_FILE_V2
        )

        assert int(replication) == 2

        # Download again to verify file content.

        readback_path = (

            Path(temporary_directory)

            / "readback.txt"
        )

        run_cluster_command(

            "hdfs",

            "dfs",

            "-get",

            SMOKE_FILE_V2,

            readback_path
        )

        assert file_sha256(readback_path) == (
            expected_sha256
        )

    print("HDFS write: PASS")
    print("HDFS read-back: PASS")
    print("SHA256 content: PASS")
    print("Requested replication: 2")

    # ==============================================
    # 14. VERIFY REAL BLOCK REPLICA LOCATIONS
    # ==============================================

    print("\n===== 13. ACTUAL REPLICA VALIDATION =====")

    def verify_smoke_replicas():

        report = run_cluster_command(

            "hdfs",

            "fsck",

            SMOKE_FILE_V2,

            "-files",

            "-blocks",

            "-locations"
        )

        if "Status: HEALTHY" not in report:

            return None

        if not re.search(

            r"Live_repl=2\b",

            report
        ):

            return None

        # Match the transfer port of each
        # registered DataNode in the fsck report.

        observed_ports = {

            port

            for port in expected_transfer_ports

            if re.search(

                rf":{port}\b",

                report
            )
        }

        if len(observed_ports) != 2:

            return None

        return {

            "report": report,

            "replica_ports": sorted(observed_ports)
        }

    replica_verification = wait_until(

        "Two physical block copies on distinct DataNodes",

        verify_smoke_replicas,

        timeout=120
    )

    print(replica_verification["report"])

    print(

        "Replica DataNode ports:",

        replica_verification["replica_ports"]
    )

    print("Actual HDFS block replication: 2/2 PASS")

    # ==============================================
    # 15. FINAL HEALTH CHECK
    # ==============================================

    print("\n===== 14. FINAL CLUSTER HEALTH =====")

    verify_processes_alive()

    final_datanodes = get_live_datanodes()

    final_nodemanagers = get_running_nodemanagers()

    assert len(final_datanodes) == 3

    assert len(final_nodemanagers) == 3

    assert len(DISTRIBUTED_PROCESSES) == 10

    raw_exists = subprocess.run(

        [

            str(DH_HOME / "bin/hdfs"),

            "dfs",

            "-test",

            "-e",

            "/taxi-bigdata/raw"
        ],

        env=MASTER_ENV,

        capture_output=True,

        text=True,

        timeout=30
    )

    assert raw_exists.returncode == 1

    assert not raw_exists.stderr.strip()

    print("DataNodes: 3/3 LIVE")

    print("NodeManagers: 3/3 RUNNING")

    print("Hadoop daemon processes: 10/10 RUNNING")

    print("Raw data uploaded: NO")

    print(

        "Available RAM GiB:",

        round(
            psutil.virtual_memory().available / GiB,
            2
        )
    )

    # ==============================================
    # 16. PROTECT PERSISTENT PROJECT FILES
    # ==============================================

    print("\n===== 15. PROJECT PROTECTION =====")

    for relative_path, expected_hash in (

        DISTRIBUTED_PREFLIGHT_RESULT[
            "protected_hashes"
        ].items()
    ):

        assert protected_file_sha256(

            ROOT / relative_path

        ) == expected_hash

    print("Protected project files: UNCHANGED")

    print("Original configurations: PRESERVED")

    print("Previous experiments deleted: NO")

except BaseException as error:

    print("\n===== DISTRIBUTED CLUSTER STARTUP FAILED =====")

    print(type(error).__name__, str(error))

    # Preserve diagnostic logs.

    for name, path in DISTRIBUTED_LOGS.items():

        if path.is_file():

            print(f"\n--- {name}: last 20 log lines ---")

            lines = path.read_text(

                errors="replace"

            ).splitlines()

            print("\n".join(lines[-20:]))

    stop_owned_processes()

    DISTRIBUTED_HADOOP_RESULT = {

        "status": "FAIL",

        "error": str(error),

        "runtime_root": str(DR_ROOT),

        "logs": {

            name: str(path)

            for name, path in DISTRIBUTED_LOGS.items()
        },

        "metadata_retained": True,

        "previous_experiments_deleted": False
    }

    print("Processes created by this cell: STOPPED")

    print("Diagnostic logs: RETAINED")

    print("New cluster metadata: RETAINED")

    print("Do not reformat or rerun automatically.")

    raise

# ==================================================
# 17. FINAL ACCEPTANCE RESULT
# ==================================================

DISTRIBUTED_HADOOP_RESULT = {

    "status": "PASS",

    "deployment_method": "MULTI_PROCESS_LOOPBACK",

    "physical_hosts": 1,

    "hard_resource_isolation": False,

    "cluster_id": CLUSTER_ID_V2,

    "hdfs_uri": HDFS_URI_V2,

    "namenode_http": NN_HTTP,

    "resource_manager_http": RM_HTTP,

    "master_conf_dir": str(MASTER_CONF),

    "worker_count": 3,

    "datanodes": 3,

    "datanode_uuids": datanode_uuids,

    "datanode_transfer_ports": sorted(
        datanode_transfer_ports
    ),

    "nodemanagers": 3,

    "nodemanager_ids": sorted(
        actual_nm_ids
    ),

    "daemon_count": 10,

    "daemon_pids": {

        name: process.pid

        for name, process in DISTRIBUTED_PROCESSES.items()
    },

    "yarn_memory_mb": total_yarn_memory,

    "yarn_vcores": total_yarn_vcores,

    "hdfs_replication": 2,

    "actual_smoke_block_replicas": 2,

    "smoke_replica_ports": (
        replica_verification["replica_ports"]
    ),

    "smoke_file": SMOKE_FILE_V2,

    "smoke_file_sha256": expected_sha256,

    "raw_data_uploaded": False,

    "spark_yarn_execution": "NOT_TESTED_YET",

    "mapreduce_multiworker_execution": "NOT_TESTED_YET",

    "previous_experiments_deleted": False,

    "elapsed_seconds": round(

        time.perf_counter() - d2b2_start,

        2
    )
}

print("\n===== DISTRIBUTED HADOOP SUMMARY =====")

print("Fresh distributed cluster: INITIALIZED")
print("NameNode: READY")
print("SecondaryNameNode: READY")
print("DataNodes: 3/3 LIVE")
print("DataNode UUIDs: 3/3 UNIQUE")
print("ResourceManager: READY")
print("NodeManagers: 3/3 RUNNING")
print("JobHistoryServer: READY")
print("Hadoop daemon processes: 10/10 RUNNING")
print("YARN memory: 24576 MB")
print("YARN vcores: 6")
print("HDFS requested replication: 2")
print("HDFS actual smoke block replicas: 2/2 PASS")
print("HDFS SHA256 read-back: PASS")
print("Physical hosts: 1")
print("Hard resource isolation: NOT ENABLED")
print("Spark on YARN: NOT TESTED YET")
print("Multi-worker MapReduce: NOT TESTED YET")
print("Raw data uploaded: NO")
print("Previous experiments deleted: NO")

print(

    "Elapsed seconds:",

    DISTRIBUTED_HADOOP_RESULT["elapsed_seconds"]
)

print("\n===== DISTRIBUTED CELL 2B.2: PASS =====")