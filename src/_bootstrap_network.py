# CELL 2B.1 — MULTI-PROCESS NETWORK VALIDATION

import os
import sys
import json
import time
import uuid
import socket
import select
import subprocess

from pathlib import Path

d2b1_start = time.perf_counter()

assert DISTRIBUTED_SOFTWARE_RESULT["status"] == "PASS"

# ==================================================
# 1. PROJECT PROTECTION
# ==================================================

print("===== 1. PROJECT PROTECTION =====")

for relative_path, expected_hash in (
    DISTRIBUTED_PREFLIGHT_RESULT["protected_hashes"].items()
):

    assert protected_file_sha256(
        ROOT / relative_path
    ) == expected_hash

print("Protected project files: PASS")

# ==================================================
# 2. DEFINE CLUSTER TOPOLOGY
# ==================================================

print("\n===== 2. MULTI-PROCESS TOPOLOGY =====")

CLUSTER_NETWORK = {

    "deployment_method": "MULTI_PROCESS_LOOPBACK",

    "physical_hosts": 1,

    "network_namespace_isolation": False,

    "hard_resource_isolation": False,

    "master": {

        "hostname": "127.0.0.1",

        "ip": "127.0.0.1",

        "ports": {

            "namenode_rpc": 9000,

            "namenode_http": 9870,

            "secondary_namenode_http": 9868,

            "resource_manager_scheduler": 8030,

            "resource_manager_tracker": 8031,

            "resource_manager_client": 8032,

            "resource_manager_admin": 8033,

            "resource_manager_http": 8088,

            "job_history_rpc": 10020,

            "job_history_http": 19888,

            "spark_driver": 19000,

            "spark_block_manager": 19001
        }
    },

    "workers": []
}

for i in range(1, 4):

    base_port = 11000 + (i - 1) * 1000

    worker = {

        "worker_id": i,

        "name": f"taxi-worker{i}",

        "hostname": f"127.0.0.{i+1}",

        "ip": f"127.0.0.{i+1}",

        "ports": {

            "datanode_transfer": base_port + 1,

            "datanode_ipc": base_port + 2,

            "datanode_http": base_port + 3,

            "datanode_https": base_port + 4,

            "nodemanager_rpc": base_port + 5,

            "nodemanager_localizer": base_port + 6,

            "nodemanager_http": base_port + 7,

            "mapreduce_shuffle": base_port + 8,

            "nodemanager_collector": base_port + 9
        },

        "runtime_directory": str(

            DISTRIBUTED_RUNTIME_ROOT

            / "workers"

            / f"worker{i}"
        ),

        "yarn_memory_mb": 8192,

        "yarn_vcores": 2
    }

    CLUSTER_NETWORK["workers"].append(worker)

CLUSTER_NETWORK["hdfs_replication"] = 2

print(json.dumps(CLUSTER_NETWORK, indent=2))

# ==================================================
# 3. VERIFY NO NETWORK RESOURCES WERE LEFT
# ==================================================

print("\n===== 3. PREVIOUS NETWORK CLEANUP =====")

links_result = subprocess.run(

    ["ip", "-j", "link", "show"],

    capture_output=True,

    text=True,

    check=True,

    timeout=20
)

existing_links = {

    item["ifname"]

    for item in json.loads(links_result.stdout)
}

old_interfaces = {

    "taxibr0",

    "taxivh1", "taxivh2", "taxivh3",

    "taxivw1", "taxivw2", "taxivw3"
}

assert not existing_links.intersection(
    old_interfaces
)

namespace_result = subprocess.run(

    ["ip", "netns", "list"],

    capture_output=True,

    text=True,

    check=True,

    timeout=20
)

existing_namespaces = {

    line.split()[0]

    for line in namespace_result.stdout.splitlines()

    if line.strip()
}

assert not existing_namespaces.intersection({

    "taxi-worker1",

    "taxi-worker2",

    "taxi-worker3"
})

print("Previous bridge: ABSENT")
print("Previous veth interfaces: ABSENT")
print("Previous worker namespaces: ABSENT")
print("Network cleanup: VERIFIED")

# ==================================================
# 4. ADAPTIVE SERVICE PORT ALLOCATION
# ==================================================

print("\n===== 4. ADAPTIVE SERVICE PORT ALLOCATION =====")

import errno
import socket
import subprocess

nodes = [
    CLUSTER_NETWORK["master"],
    *CLUSTER_NETWORK["workers"]
]

# --------------------------------------------------
# 4.1. Collect requested service ports
# --------------------------------------------------

requested_ports = []

for node in nodes:

    for service, port in node["ports"].items():

        requested_ports.append({
            "node": node.get("name", "master"),
            "ip": node["ip"],
            "service": service,
            "requested_port": port
        })

preferred_ports = {
    item["requested_port"]
    for item in requested_ports
}

assert len(requested_ports) == 39

assert len(preferred_ports) == 39

print("Requested service ports:", len(requested_ports))

# --------------------------------------------------
# 4.2. Port reservation utilities
# --------------------------------------------------

listeners = []

assigned_ports = set()

port_adjustments = []

endpoints = []


def reserve_port(port):

    listener = socket.socket(
        socket.AF_INET,
        socket.SOCK_STREAM
    )

    try:

        listener.bind(("0.0.0.0", port))

    except OSError as error:

        listener.close()

        if error.errno == errno.EADDRINUSE:

            return None

        raise

    return listener


def inspect_occupied_port(port):

    result = subprocess.run(
        ["ss", "-ltnp"],
        capture_output=True,
        text=True,
        timeout=10
    )

    matching_lines = []

    for line in result.stdout.splitlines():

        fields = line.split()

        if len(fields) < 5:

            continue

        local_address = fields[3]

        if local_address.rsplit(":", 1)[-1] == str(port):

            matching_lines.append(line)

    if matching_lines:

        for line in matching_lines:

            print("    ", line)

    else:

        print(
            "    No listening process identified by ss."
        )

    return matching_lines


# Read the system's ephemeral port range.

ephemeral_range = Path(
    "/proc/sys/net/ipv4/ip_local_port_range"
)

if ephemeral_range.is_file():

    ephemeral_low, ephemeral_high = map(
        int,
        ephemeral_range.read_text().split()
    )

else:

    ephemeral_low, ephemeral_high = 32768, 60999

print(
    "Ephemeral port range:",
    ephemeral_low,
    "-",
    ephemeral_high
)

# --------------------------------------------------
# 4.3. Resolve all service ports
# --------------------------------------------------

try:

    for node in nodes:

        node_name = node.get("name", "master")

        for service, requested_port in list(
            node["ports"].items()
        ):

            selected_port = requested_port

            listener = reserve_port(requested_port)

            # --------------------------------------
            # Requested port is occupied
            # --------------------------------------

            if listener is None:

                print(
                    f"\n{node_name} | "
                    f"{service} | "
                    f"{requested_port}: OCCUPIED"
                )

                process_evidence = inspect_occupied_port(
                    requested_port
                )

                # Search a controlled alternative
                # port range outside ephemeral ports.

                selected_port = None

                for candidate in range(21000, 30000):

                    if candidate in assigned_ports:

                        continue

                    if candidate in preferred_ports:

                        continue

                    if (
                        ephemeral_low
                        <= candidate
                        <= ephemeral_high
                    ):

                        continue

                    alternative = reserve_port(candidate)

                    if alternative is not None:

                        listener = alternative

                        selected_port = candidate

                        break

                if selected_port is None:

                    raise RuntimeError(
                        f"No available port for "
                        f"{node_name}.{service}"
                    )

                port_adjustments.append({

                    "node": node_name,

                    "service": service,

                    "original_port": requested_port,

                    "replacement_port": selected_port,

                    "reason": "ADDRESS_ALREADY_IN_USE",

                    "process_evidence": process_evidence
                })

                print(
                    f"    Replacement port: "
                    f"{selected_port}"
                )

            # --------------------------------------
            # Reserve and record selected port
            # --------------------------------------

            listeners.append(listener)

            assert selected_port not in assigned_ports

            assigned_ports.add(selected_port)

            node["ports"][service] = selected_port

            endpoints.append({

                "node": node_name,

                "ip": node["ip"],

                "service": service,

                "requested_port": requested_port,

                "port": selected_port
            })

            print(
                f"{node_name} | "
                f"{service} | "
                f"{selected_port}: RESERVED"
            )

    # All selected ports are held simultaneously.

    assert len(listeners) == 39

    assert len(assigned_ports) == 39

    assert len(endpoints) == 39

    all_ports = [
        endpoint["port"]
        for endpoint in endpoints
    ]

    assert len(all_ports) == len(set(all_ports))

    print("\nSimultaneous port reservation: 39/39 PASS")

finally:

    # Release every temporary reservation.
    # No service is stopped or modified.

    for listener in listeners:

        listener.close()

# --------------------------------------------------
# 4.4. Save resolved topology in memory
# --------------------------------------------------

CLUSTER_NETWORK["port_allocation"] = {

    "strategy": "PREFERRED_WITH_ADAPTIVE_FALLBACK",

    "fallback_range": [21000, 29999],

    "requested_ports": len(requested_ports),

    "resolved_ports": len(assigned_ports),

    "adjustments": port_adjustments,

    "validation": "PASS",

    "reservation_released": True
}

print("\n===== PORT ALLOCATION SUMMARY =====")

print("Requested service ports:", len(requested_ports))

print("Resolved service ports:", len(assigned_ports))

print("Adjusted ports:", len(port_adjustments))

print("Unique service ports:", len(all_ports))

print("Service port conflicts: NONE AT PROBE TIME")

print("Temporary port reservations: RELEASED")

print("Existing system processes terminated: NO")

if port_adjustments:

    print("\nPort adjustments:")

    print(
        json.dumps(
            port_adjustments,
            indent=2
        )
    )

print("\nAdaptive port allocation: PASS")

# ==================================================
# 5. DEFINE TEMPORARY SERVER AND CLIENT
# ==================================================

SERVER_CODE = r"""
import sys
import os
import socket

ip = sys.argv[1]
token = sys.argv[2].encode()

with socket.socket(
    socket.AF_INET,
    socket.SOCK_STREAM
) as server:

    server.bind((ip, 0))

    server.listen(8)

    server.settimeout(60)

    print(

        f"READY {os.getpid()} {server.getsockname()[1]}",

        flush=True
    )

    # Each node receives exactly three
    # connections from the other nodes.

    for _ in range(3):

        connection, peer = server.accept()

        with connection:

            connection.settimeout(5)

            data = b""

            while len(data) < len(token):

                chunk = connection.recv(
                    len(token) - len(data)
                )

                if not chunk:

                    break

                data += chunk

            assert data == token

            connection.sendall(token)
"""

CLIENT_CODE = r"""
import sys
import socket

source = sys.argv[1]
destination = sys.argv[2]
port = int(sys.argv[3])
token = sys.argv[4].encode()

with socket.create_connection(

    (destination, port),

    timeout=5,

    source_address=(source, 0)

) as connection:

    connection.settimeout(5)

    connection.sendall(token)

    data = b""

    while len(data) < len(token):

        chunk = connection.recv(
            len(token) - len(data)
        )

        if not chunk:

            break

        data += chunk

    assert data == token

    assert connection.getsockname()[0] == source

print("PASS")
"""

# ==================================================
# 6. CREATE INDEPENDENT TEST PROCESSES
# ==================================================

print("\n===== 5. INDEPENDENT PROCESS TEST =====")

test_token = uuid.uuid4().hex

servers = []

test_nodes = []

connectivity_results = []

try:

    for node in nodes:

        process = subprocess.Popen(

            [

                sys.executable,

                "-u",

                "-c",

                SERVER_CODE,

                node["ip"],

                test_token
            ],

            stdout=subprocess.PIPE,

            stderr=subprocess.PIPE,

            text=True
        )

        servers.append(process)

        ready, _, _ = select.select(

            [process.stdout],

            [],

            [],

            10
        )

        assert ready, "Server readiness timeout."

        output = process.stdout.readline().strip()

        fields = output.split()

        assert len(fields) == 3

        assert fields[0] == "READY"

        pid = int(fields[1])

        port = int(fields[2])

        test_nodes.append({

            "name": node.get("name", "master"),

            "ip": node["ip"],

            "pid": pid,

            "port": port
        })

        print(

            f"{node.get('name', 'master')} | "

            f"PID: {pid} | "

            f"{node['ip']}:{port} | READY"
        )

    assert len({

        node["pid"]

        for node in test_nodes

    }) == 4

    print("Independent server processes: 4/4 PASS")

    # ==============================================
    # ALL-TO-ALL TCP CONNECTIVITY
    # ==============================================

    print("\n===== 6. ALL-TO-ALL CONNECTIVITY =====")

    for source in test_nodes:

        for destination in test_nodes:

            if source["name"] == destination["name"]:

                continue

            result = subprocess.run(

                [

                    sys.executable,

                    "-c",

                    CLIENT_CODE,

                    source["ip"],

                    destination["ip"],

                    str(destination["port"]),

                    test_token
                ],

                capture_output=True,

                text=True,

                timeout=15
            )

            assert result.returncode == 0, (

                result.stderr
            )

            assert result.stdout.strip() == "PASS"

            connectivity_results.append({

                "source": source["name"],

                "destination": destination["name"],

                "status": "PASS"
            })

            print(

                f"{source['name']} -> "

                f"{destination['name']}: PASS"
            )

    assert len(connectivity_results) == 12

    for process in servers:

        stdout, stderr = process.communicate(
            timeout=15
        )

        assert process.returncode == 0, stderr

    print("TCP connectivity: 12/12 PASS")

finally:

    for process in servers:

        if process.poll() is None:

            process.terminate()

            try:

                process.wait(timeout=5)

            except subprocess.TimeoutExpired:

                process.kill()

                process.wait()

# ==================================================
# 7. RESOURCE BUDGET VALIDATION
# ==================================================

print("\n===== 7. WORKER RESOURCE BUDGET =====")

import psutil

available_ram_gib = (

    psutil.virtual_memory().available / 1024**3
)

available_cores = len(os.sched_getaffinity(0))

total_yarn_memory_mb = sum(

    worker["yarn_memory_mb"]

    for worker in CLUSTER_NETWORK["workers"]
)

total_yarn_vcores = sum(

    worker["yarn_vcores"]

    for worker in CLUSTER_NETWORK["workers"]
)

assert available_cores >= total_yarn_vcores + 2

assert available_ram_gib >= (

    total_yarn_memory_mb / 1024 + 12
)

print("CPU cores:", available_cores)

print("YARN vcore budget:", total_yarn_vcores)

print("YARN memory MB:", total_yarn_memory_mb)

print("Available RAM GiB:", round(available_ram_gib, 2))

print("Worker resource budget: PASS")

print("Hard resource isolation: NOT ENABLED")

# ==================================================
# 8. VERIFY PROJECT PROTECTION
# ==================================================

print("\n===== 8. FINAL PROJECT PROTECTION =====")

for relative_path, expected_hash in (

    DISTRIBUTED_PREFLIGHT_RESULT[
        "protected_hashes"
    ].items()
):

    assert protected_file_sha256(

        ROOT / relative_path

    ) == expected_hash

assert all(

    process.poll() is not None

    for process in servers
)

print("Protected project files: UNCHANGED")
print("Temporary TCP servers: STOPPED")
print("Persistent network changes: NONE")
print("Previous experiments deleted: NO")

# ==================================================
# 9. ACCEPTANCE RESULT
# ==================================================

DISTRIBUTED_NETWORK_RESULT = {

    "status": "PASS",

    "deployment_method": "MULTI_PROCESS_LOOPBACK",

    "cluster_network": CLUSTER_NETWORK,

    "physical_hosts": 1,

    "worker_count": 3,

    "unique_service_ports": len(all_ports),

    "port_allocation_strategy": (
      "PREFERRED_WITH_ADAPTIVE_FALLBACK"
    ),

    "port_adjustments": port_adjustments,

    "adjusted_port_count": len(port_adjustments),

    "port_conflicts": False,

    "independent_test_processes": 4,

    "connectivity_tests": connectivity_results,

    "connectivity_passed": 12,

    "connectivity_total": 12,

    "hard_resource_isolation": False,

    "network_namespace_isolation": False,

    "bridge_required": False,

    "previous_network_cleanup": "VERIFIED",

    "temporary_servers_stopped": True,

    "hadoop_services_started": False,

    "namenode_formatted": False,

    "raw_data_uploaded": False,

    "previous_experiments_deleted": False,

    "elapsed_seconds": round(

        time.perf_counter() - d2b1_start,

        2
    )
}

print("\n===== MULTI-PROCESS NETWORK SUMMARY =====")

print("Previous network cleanup: VERIFIED")
print("Worker topology: 3 logical workers")
print("Independent loopback endpoints: 4/4 PASS")

print(
    "Service ports:",
    len(all_ports),
    "/",
    len(all_ports),
    "PASS"
)

print("Independent server processes: 4/4 PASS")
print("All-to-all TCP connectivity: 12/12 PASS")
print("Worker resource budget: PASS")
print("Linux Bridge required: NO")
print("Network changes: NONE")
print("Hard resource isolation: NOT ENABLED")
print("Temporary TCP servers: STOPPED")
print("Hadoop services started: NO")
print("NameNode formatted: NO")
print("Raw data uploaded: NO")
print("Previous experiments deleted: NO")

print(

    "Elapsed seconds:",

    DISTRIBUTED_NETWORK_RESULT["elapsed_seconds"]
)

print("\n===== DISTRIBUTED CELL 2B.1: PASS =====")