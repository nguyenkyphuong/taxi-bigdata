# CELL 4 — FULL HDFS RECOVERY & REPLICATION VALIDATION

import os
import re
import csv
import json
import math
import time
import shutil
import hashlib
import subprocess
import urllib.request
import urllib.parse

from pathlib import Path
from collections import Counter, defaultdict

import psutil

d4_start = time.perf_counter()

assert DISTRIBUTED_HADOOP_RESULT["status"] == "PASS"



GiB = 1024**3

RAW_ROOT = ROOT / "data/raw"

RAW_HDFS_ROOT = "/taxi-bigdata/raw"

EXPECTED_FILES = 129
EXPECTED_BYTES = 13_546_657_761

EXPECTED_SERVICE_FILES = {
    "yellow": 97,
    "green": 26,
    "uber": 6
}

REPLICATION = 2
BLOCK_SIZE = 128 * 1024**2

# ==================================================
# 1. CLUSTER HEALTH
# ==================================================

print("===== 1. CLUSTER HEALTH =====")

verify_processes_alive()

assert len(get_live_datanodes()) == 3
assert len(get_running_nodemanagers()) == 3
assert not active_yarn_apps()

assert "OFF" in run_cluster_command(
    "hdfs", "dfsadmin", "-safemode", "get"
)

print("DataNodes: 3/3 LIVE")
print("NodeManagers: 3/3 RUNNING")
print("YARN applications: IDLE")
print("HDFS safe mode: OFF")
print("HDFS URI:", HDFS_URI_V2)

# ==================================================
# 2. PROJECT PROTECTION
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

assert RAW_ROOT.is_dir()
assert MANIFEST_PATH.is_file()

manifest_hash_before = file_sha256(
    MANIFEST_PATH
)

print("Source manifest: PROTECTED")
print("Google Drive raw files: READ ONLY")
print("Previous experiment cleanup: DEFERRED")

# ==================================================
# 3. READ AND VALIDATE MANIFEST
# ==================================================

print("\n===== 3. MANIFEST VALIDATION =====")

with MANIFEST_PATH.open(
    "r",
    encoding="utf-8-sig",
    newline=""
) as file:

    reader = csv.DictReader(file)

    manifest_headers = reader.fieldnames

    manifest_rows = list(reader)

assert manifest_headers is not None
assert len(manifest_rows) == EXPECTED_FILES

print("Manifest columns:", manifest_headers)
print("Manifest records:", len(manifest_rows))

def normalize_header(value):

    return re.sub(
        r"[^a-z0-9]",
        "",
        value.lower()
    )


normalized_headers = {
    normalize_header(name): name
    for name in manifest_headers
}


def identify_column(candidates):

    for candidate in candidates:

        key = normalize_header(candidate)

        if key in normalized_headers:

            return normalized_headers[key]

    return None


sha_column = identify_column([
    "sha256",
    "sha256_hash",
    "checksum_sha256",
    "file_sha256"
])

if sha_column is None:

    sha_candidates = [

        name

        for name in manifest_headers

        if all(

            re.fullmatch(
                r"[a-fA-F0-9]{64}",
                str(row[name]).strip()
            )

            for row in manifest_rows
        )
    ]

    assert len(sha_candidates) == 1, (
        "Cannot identify SHA256 column",
        manifest_headers
    )

    sha_column = sha_candidates[0]

size_column = identify_column([
    "size_bytes",
    "file_size_bytes",
    "bytes",
    "file_bytes",
    "file_size",
    "size"
])

assert size_column is not None, (
    "Cannot identify file size column",
    manifest_headers
)

assert sum(
    int(row[size_column])
    for row in manifest_rows
) == EXPECTED_BYTES

print("SHA256 column:", sha_column)
print("Size column:", size_column)

# ==================================================
# 4. INVENTORY GOOGLE DRIVE RAW FILES
# ==================================================

print("\n===== 4. SOURCE FILE INVENTORY =====")

source_files = sorted(

    path

    for path in RAW_ROOT.rglob("*")

    if path.is_file()
    and path.suffix.lower() == ".csv"
)

assert len(source_files) == EXPECTED_FILES, (
    f"Unexpected CSV count: {len(source_files)}"
)

source_inventory = []

for path in source_files:

    assert not path.is_symlink()

    relative_path = path.relative_to(
        RAW_ROOT
    ).as_posix()

    source_inventory.append({

        "local_path": path,

        "relative_path": relative_path,

        "size_bytes": path.stat().st_size
    })

assert sum(

    item["size_bytes"]

    for item in source_inventory

) == EXPECTED_BYTES

# Identify manifest rows by complete relative path,
# or by unique filename with matching file size.

path_columns = [

    name

    for name in manifest_headers

    if any(

        term in normalize_header(name)

        for term in [
            "path",
            "filename",
            "filepath",
            "relative",
            "local",
            "hdfs",
            "file"
        ]
    )

    and name not in {sha_column, size_column}
]

assert path_columns, (
    "No manifest path column found",
    manifest_headers
)

validated_manifest = []

matched_source_paths = set()

for row in manifest_rows:

    expected_size = int(
        row[size_column]
    )

    expected_sha256 = str(
        row[sha_column]
    ).strip().lower()

    assert re.fullmatch(

        r"[a-f0-9]{64}",

        expected_sha256
    )

    candidates = []

    for item in source_inventory:

        if item["size_bytes"] != expected_size:
            continue

        relative = item["relative_path"]

        for column in path_columns:

            value = str(

                row.get(column, "")

            ).strip().replace("\\", "/")

            value = value.removeprefix("./")

            if (

                value == relative

                or value.endswith("/" + relative)

            ):

                candidates.append(item)
                break

    if not candidates:

        for item in source_inventory:

            if item["size_bytes"] != expected_size:
                continue

            filename = Path(
                item["relative_path"]
            ).name

            if any(

                str(row.get(column, ""))
                .strip()
                .replace("\\", "/")
                .rsplit("/", 1)[-1] == filename

                for column in path_columns
            ):

                candidates.append(item)

    assert len(candidates) == 1, (
        "Missing or ambiguous source file",
        row,
        [
            item["relative_path"]
            for item in candidates
        ]
    )

    item = candidates[0]

    relative = item["relative_path"]

    assert relative not in matched_source_paths

    matched_source_paths.add(relative)

    path_lower = relative.lower()

    service_matches = [

        service

        for service in EXPECTED_SERVICE_FILES

        if service in path_lower
    ]

    assert len(service_matches) == 1, relative

    service = service_matches[0]

    validated_manifest.append({

        "local_path": item["local_path"],

        "relative_path": relative,

        "hdfs_path": (
            RAW_HDFS_ROOT + "/" + relative
        ),

        "service": service,

        "size_bytes": expected_size,

        "sha256": expected_sha256
    })

assert len(matched_source_paths) == EXPECTED_FILES

service_counts = Counter(

    item["service"]

    for item in validated_manifest
)

assert dict(service_counts) == (
    EXPECTED_SERVICE_FILES
)

print("Source CSV files: 129/129 PASS")
print("Source file sizes: 129/129 PASS")
print("Manifest path matching: 129/129 PASS")

for service, count in sorted(
    service_counts.items()
):

    print(f"{service}: {count} files")

print("Total source bytes:", EXPECTED_BYTES)

# ==================================================
# 5. WEBHDFS METADATA UTILITIES
# ==================================================

print("\n===== 5. WEBHDFS VALIDATION =====")

def webhdfs_url(path, operation):

    return (

        NN_HTTP

        + "/webhdfs/v1"

        + urllib.parse.quote(
            path,
            safe="/"
        )

        + "?"

        + urllib.parse.urlencode({

            "op": operation,

            "user.name": "root"
        })
    )


def webhdfs_status(path):

    try:

        return get_local_json(

            webhdfs_url(
                path,
                "GETFILESTATUS"
            )

        )["FileStatus"]

    except urllib.error.HTTPError as error:

        if error.code == 404:

            return None

        raise


def webhdfs_inventory(directory):

    status = webhdfs_status(directory)

    if status is None:

        return {}

    assert status["type"] == "DIRECTORY"

    inventory = {}

    pending = [directory]

    while pending:

        current = pending.pop()

        result = get_local_json(

            webhdfs_url(
                current,
                "LISTSTATUS"
            )

        )

        children = result[
            "FileStatuses"
        ]["FileStatus"]

        for child in children:

            path = (

                current.rstrip("/")

                + "/"

                + child["pathSuffix"]
            )

            if child["type"] == "DIRECTORY":

                pending.append(path)

            elif child["type"] == "FILE":

                inventory[path] = {

                    "size_bytes": int(
                        child["length"]
                    ),

                    "replication": int(
                        child["replication"]
                    ),

                    "block_size": int(
                        child["blockSize"]
                    )
                }

            else:

                raise RuntimeError(
                    f"Unsupported entry: {path}"
                )

    return inventory


def verify_hdfs_content(path):
    return checksum_adapter.checksum(path)

checksum_method = "WEBHDFS_STREAMING_WITH_NATIVE_TRANSPORT_FALLBACK"

# 6. CHECK EXISTING HDFS FILES
# ==================================================

print("\n===== 6. EXISTING HDFS INVENTORY =====")

existing_raw = webhdfs_inventory(
    RAW_HDFS_ROOT
)

expected_paths = {

    item["hdfs_path"]

    for item in validated_manifest
}

unexpected_paths = (

    set(existing_raw)

    - expected_paths
)

assert not unexpected_paths, (
    "Unexpected HDFS raw files found",
    sorted(unexpected_paths)
)

missing_files = []
existing_files = []

for item in validated_manifest:

    path = item["hdfs_path"]

    if path not in existing_raw:

        missing_files.append(item)

    else:

        actual = existing_raw[path]

        assert actual["size_bytes"] == (
            item["size_bytes"]
        ), f"Existing file size mismatch: {path}"

        assert actual["replication"] == (
            REPLICATION
        ), f"Existing replication mismatch: {path}"

        assert actual["block_size"] == (
            BLOCK_SIZE
        ), f"Existing block size mismatch: {path}"

        existing_files.append(item)

preverified_existing = {}
for item in existing_files:
    actual = verify_hdfs_content(item["hdfs_path"])
    assert actual == {"size_bytes": item["size_bytes"], "sha256": item["sha256"]}, item["hdfs_path"]
    preverified_existing[item["hdfs_path"]] = actual

print("Existing files:", len(existing_files))
print("Missing files:", len(missing_files))
print("Unexpected files: 0")
print("Existing files overwrite: FORBIDDEN")

# ==================================================
# 7. PHYSICAL DISK PREFLIGHT
# ==================================================

print("\n===== 7. PHYSICAL DISK PREFLIGHT =====")

disk_before = shutil.disk_usage(
    DR_ROOT
)

missing_logical_bytes = sum(

    item["size_bytes"]

    for item in missing_files
)

required_replica_bytes = (

    missing_logical_bytes

    * REPLICATION
)

# 10% overhead allowance plus 30 GiB
# local processing reserve.

required_disk_bytes = (

    math.ceil(required_replica_bytes * 1.10)
    + missing_logical_bytes
    + 30 * GiB
)

assert disk_before.free >= (
    required_disk_bytes
), "Insufficient underlying physical storage."

print(

    "Physical disk free GiB:",

    round(
        disk_before.free / GiB,
        2
    )
)

print(

    "Missing logical data GiB:",

    round(
        missing_logical_bytes / GiB,
        2
    )
)

print(

    "Required replicated storage GiB:",

    round(
        required_replica_bytes / GiB,
        2
    )
)

print(

    "Required storage with safety reserve GiB:",

    round(
        required_disk_bytes / GiB,
        2
    )
)

print("Physical storage budget: PASS")

print(
    "Aggregate DataNode capacity: "
    "NOT USED FOR STORAGE BUDGET"
)

# ==================================================
# 8. UPLOAD MISSING FILES ONLY
# ==================================================

print("\n===== 8. HDFS RAW DATA UPLOAD =====")

upload_start = time.perf_counter()

run_cluster_command(

    "hdfs",
    "dfs",
    "-mkdir",
    "-p",
    RAW_HDFS_ROOT
)

upload_groups = defaultdict(list)

for item in missing_files:

    parent = item["hdfs_path"].rsplit(
        "/",
        1
    )[0]

    upload_groups[parent].append(item)

uploaded_files = 0

uploaded_bytes = 0

for parent, items in sorted(
    upload_groups.items()
):

    verify_processes_alive()

    assert len(get_live_datanodes()) == 3

    run_cluster_command(

        "hdfs",
        "dfs",
        "-mkdir",
        "-p",
        parent
    )

    for item in items:

        assert item[
            "local_path"
        ].stat().st_size == item[
            "size_bytes"
        ]

        assert webhdfs_status(

            item["hdfs_path"]

        ) is None, (

            "Destination already exists:",

            item["hdfs_path"]
        )

    group_bytes = sum(

        item["size_bytes"]

        for item in items
    )

    assert shutil.disk_usage(
        DR_ROOT
    ).free >= (

        math.ceil(
            group_bytes
            * REPLICATION
            * 1.10
        )

        + 30 * GiB
    )

    print(

        f"Uploading {len(items)} files | "

        f"{group_bytes / GiB:.3f} GiB | "

        f"{parent}",

        flush=True
    )

    # No -f option: existing destinations
    # must never be overwritten.

    run_cluster_command(

        "hdfs",

        "dfs",

        "-put",

        "-t",

        "2",

        *[
            str(item["local_path"])
            for item in items
        ],

        parent,

        timeout=1800
    )

    for item in items:

        status = webhdfs_status(

            item["hdfs_path"]
        )

        assert status is not None

        assert int(status["length"]) == (
            item["size_bytes"]
        )

        assert int(status["replication"]) == (
            REPLICATION
        )

    uploaded_files += len(items)
    uploaded_bytes += group_bytes

    print(

        f"Upload progress: "

        f"{uploaded_files}/{len(missing_files)}",

        flush=True
    )

upload_seconds = (
    time.perf_counter() - upload_start
)

print("New files uploaded:", uploaded_files)
print("Existing files reused:", len(existing_files))

print(

    "Upload seconds:",

    round(upload_seconds, 2)
)

# ==================================================
# 9. COMPLETE HDFS INVENTORY VALIDATION
# ==================================================

print("\n===== 9. FULL INVENTORY VALIDATION =====")

complete_inventory = webhdfs_inventory(

    RAW_HDFS_ROOT
)

assert set(complete_inventory) == expected_paths

assert len(complete_inventory) == EXPECTED_FILES

assert sum(

    item["size_bytes"]

    for item in complete_inventory.values()

) == EXPECTED_BYTES

for item in validated_manifest:

    actual = complete_inventory[
        item["hdfs_path"]
    ]

    assert actual["size_bytes"] == (
        item["size_bytes"]
    )

    assert actual["replication"] == REPLICATION

    assert actual["block_size"] == BLOCK_SIZE

print("HDFS raw files: 129/129 PASS")
print("HDFS raw bytes:", EXPECTED_BYTES)
print("Requested replication: 129/129 PASS")
print("Block size: 128 MiB")
print("Unexpected files: 0")

# ==================================================
# 10. FULL SHA256 CONTENT VERIFICATION
# ==================================================

print("\n===== 10. FULL SHA256 VERIFICATION =====")

sha_start = time.perf_counter()

verified_files = []

for index, item in enumerate(

    validated_manifest,

    start=1
):

    actual = (preverified_existing[item["hdfs_path"]] if not missing_files else verify_hdfs_content(item["hdfs_path"]))

    assert actual["size_bytes"] == (

        item["size_bytes"]

    ), item["hdfs_path"]

    assert actual["sha256"] == (

        item["sha256"]

    ), (

        "SHA256 MISMATCH",

        item["hdfs_path"]
    )

    verified_files.append({

        "relative_path":

            item["relative_path"],

        "hdfs_path":

            item["hdfs_path"],

        "service":

            item["service"],

        "size_bytes":

            actual["size_bytes"],

        "sha256":

            actual["sha256"],

        "status":

            "PASS"
    })

    if index % 10 == 0 or index == EXPECTED_FILES:

        print(

            f"SHA256 progress: "

            f"{index}/{EXPECTED_FILES} PASS",

            flush=True
        )

sha_seconds = time.perf_counter() - sha_start

assert len(verified_files) == EXPECTED_FILES

print("Full SHA256: 129/129 PASS")

print(

    "Verified logical bytes:",

    sum(
        item["size_bytes"]
        for item in verified_files
    )
)

print(

    "SHA256 seconds:",

    round(sha_seconds, 2)
)

# ==================================================
# 11. FULL BLOCK REPLICA VALIDATION
# ==================================================

print("\n===== 11. FULL HDFS BLOCK VALIDATION =====")

expected_block_count = sum(

    math.ceil(

        item["size_bytes"]

        / BLOCK_SIZE
    )

    for item in validated_manifest
)

port_to_worker = {

    worker["ports"]["datanode_transfer"]:

        worker["name"]

    for worker in WORKER_CONFIGS
}

def parse_raw_fsck(report):

    assert "Status: HEALTHY" in report

    block_lines = [

        line

        for line in report.splitlines()

        if re.search(

            r"Live_repl=\d+",

            line
        )
    ]

    assert len(block_lines) == (
        expected_block_count
    ), (

        len(block_lines),

        expected_block_count
    )

    blocks = []

    block_ids = set()

    for line in block_lines:

        block_match = re.search(

            r"(blk_-?\d+_\d+)\b",

            line
        )

        size_match = re.search(

            r"\blen=(\d+)",

            line
        )

        replica_match = re.search(

            r"Live_repl=(\d+)",

            line
        )

        assert block_match
        assert size_match
        assert replica_match

        block_id = block_match.group(1)

        assert block_id not in block_ids

        block_ids.add(block_id)

        block_bytes = int(
            size_match.group(1)
        )

        replicas = int(
            replica_match.group(1)
        )

        replica_ports = [

            int(port)

            for port in re.findall(

                r"DatanodeInfoWithStorage"
                r"\[[^,\]]+:(\d+),",

                line
            )
        ]

        assert replicas == REPLICATION

        assert len(replica_ports) == REPLICATION

        assert len(set(replica_ports)) == REPLICATION

        assert set(replica_ports).issubset(

            port_to_worker
        )

        blocks.append({

            "block_id": block_id,

            "logical_bytes": block_bytes,

            "replica_count": replicas,

            "workers": [

                port_to_worker[port]

                for port in replica_ports
            ]
        })

    assert sum(

        block["logical_bytes"]

        for block in blocks

    ) == EXPECTED_BYTES

    required_zero_metrics = [

        "Under-replicated blocks",

        "Over-replicated blocks",

        "Missing blocks",

        "Corrupt blocks",

        "Missing replicas"
    ]

    for name in required_zero_metrics:

        match = re.search(

            rf"{re.escape(name)}:\s*(\d+)",

            report
        )

        assert match, f"Missing FSCK metric: {name}"

        assert int(match.group(1)) == 0, (

            name,

            match.group(1)
        )

    return blocks


def full_replica_validation():

    report = run_cluster_command(

        "hdfs",

        "fsck",

        RAW_HDFS_ROOT,

        "-files",

        "-blocks",

        "-locations",

        timeout=180
    )

    blocks = parse_raw_fsck(report)

    return {

        "report": report,

        "blocks": blocks
    }


raw_fsck_result = wait_until(

    "Every raw block has two live replicas",

    full_replica_validation,

    timeout=180,

    interval=5
)

raw_blocks = raw_fsck_result["blocks"]

print("Expected logical blocks:", expected_block_count)
print("Verified logical blocks:", len(raw_blocks))

print(

    "Verified block replicas:",

    sum(
        block["replica_count"]
        for block in raw_blocks
    )
)

print("Under-replicated blocks: 0")
print("Over-replicated blocks: 0")
print("Missing blocks: 0")
print("Corrupt blocks: 0")
print("Missing replicas: 0")
print("Full raw HDFS FSCK: HEALTHY")

# ==================================================
# 12. DATANODE STORAGE DISTRIBUTION
# ==================================================

print("\n===== 12. DATANODE BLOCK DISTRIBUTION =====")

worker_replica_counts = Counter()

worker_replica_bytes = Counter()

for block in raw_blocks:

    for worker in block["workers"]:

        worker_replica_counts[worker] += 1

        worker_replica_bytes[worker] += (

            block["logical_bytes"]
        )

assert sum(

    worker_replica_counts.values()

) == (

    expected_block_count * REPLICATION
)

assert sum(

    worker_replica_bytes.values()

) == (

    EXPECTED_BYTES * REPLICATION
)

assert len(worker_replica_counts) == 3

worker_storage_distribution = {}

for worker in WORKER_CONFIGS:

    name = worker["name"]

    replica_bytes = worker_replica_bytes[name]

    storage_share = (

        replica_bytes

        / (EXPECTED_BYTES * REPLICATION)
    )

    worker_storage_distribution[name] = {

        "block_replicas":

            worker_replica_counts[name],

        "raw_replica_bytes":

            replica_bytes,

        "raw_replica_gib":

            round(
                replica_bytes / GiB,
                4
            ),

        "storage_share_percent":

            round(
                storage_share * 100,
                4
            )
    }

    print(

        f"{name} | "

        f"Blocks: {worker_replica_counts[name]} | "

        f"Raw replicas: {replica_bytes / GiB:.3f} GiB | "

        f"Share: {storage_share * 100:.2f}%"
    )

print("All three DataNodes store raw blocks: PASS")

# ==================================================
# 13. SERVICE-LEVEL INVENTORY
# ==================================================

print("\n===== 13. SERVICE-LEVEL INVENTORY =====")

service_summary = {}

for service in EXPECTED_SERVICE_FILES:

    items = [

        item

        for item in verified_files

        if item["service"] == service
    ]

    service_summary[service] = {

        "files": len(items),

        "logical_bytes": sum(

            item["size_bytes"]

            for item in items
        ),

        "sha256_verified_files": len(items)
    }

    print(

        f"{service} | "

        f"{len(items)} files | "

        f"{service_summary[service]['logical_bytes']:,} bytes"

        " | SHA256 PASS"
    )

print("All service inventories: PASS")

# ==================================================
# 14. PHYSICAL DISK OBSERVATION
# ==================================================

print("\n===== 14. PHYSICAL STORAGE OBSERVATION =====")

disk_after = shutil.disk_usage(
    DR_ROOT
)

disk_consumed = (

    disk_before.free

    - disk_after.free
)

print(

    "Disk free before GiB:",

    round(
        disk_before.free / GiB,
        2
    )
)

print(

    "Disk free after GiB:",

    round(
        disk_after.free / GiB,
        2
    )
)

print(

    "Observed disk consumption GiB:",

    round(
        disk_consumed / GiB,
        2
    )
)

print(

    "Raw replicated payload GiB:",

    round(

        EXPECTED_BYTES

        * REPLICATION

        / GiB,

        2
    )
)

assert disk_after.free >= 30 * GiB

print("Physical disk safety reserve: PASS")

# ==================================================
# 15. FINAL PROTECTION & HEALTH
# ==================================================

print("\n===== 15. FINAL PROTECTION =====")

verify_processes_alive()

assert len(get_live_datanodes()) == 3

assert len(get_running_nodemanagers()) == 3

assert not active_yarn_apps()

assert file_sha256(

    MANIFEST_PATH

) == manifest_hash_before

for relative_path, expected_hash in (

    DISTRIBUTED_PREFLIGHT_RESULT[
        "protected_hashes"
    ].items()
):

    assert protected_file_sha256(

        ROOT / relative_path

    ) == expected_hash

for item in validated_manifest:

    assert item["local_path"].stat().st_size == (

        item["size_bytes"]
    )

print("Hadoop daemons: 10/10 RUNNING")
print("DataNodes: 3/3 LIVE")
print("NodeManagers: 3/3 RUNNING")
print("Raw source sizes: UNCHANGED")
print("Manifest SHA256: UNCHANGED")
print("Protected project files: UNCHANGED")
print("Previous experiments deleted: NO")

# ==================================================
# 16. ACCEPTANCE RESULT
# ==================================================

DISTRIBUTED_RAW_RECOVERY_RESULT = {

    "status": "PASS",

    "scope": "FULL_RAW_DATA_RECOVERY",

    "hdfs_uri": HDFS_URI_V2,

    "raw_hdfs_path": RAW_HDFS_ROOT,

    "manifest_sha256": manifest_hash_before,

    "expected_files": EXPECTED_FILES,

    "verified_files": len(verified_files),

    "logical_bytes": EXPECTED_BYTES,

    "replication": REPLICATION,

    "replicated_payload_bytes": (

        EXPECTED_BYTES * REPLICATION
    ),

    "block_size_bytes": BLOCK_SIZE,

    "logical_blocks": len(raw_blocks),

    "block_replicas": sum(

        block["replica_count"]

        for block in raw_blocks
    ),

    "worker_storage_distribution":

        worker_storage_distribution,

    "service_summary":

        service_summary,

    "file_verification":

        verified_files,

    "block_verification":

        raw_blocks,

    "checksum_method":

        checksum_method,

    "sha256_verification": "129/129 PASS",

    "fsck_status": "HEALTHY",

    "missing_blocks": 0,

    "corrupt_blocks": 0,

    "under_replicated_blocks": 0,

    "missing_replicas": 0,

    "uploaded_files": uploaded_files,

    "uploaded_bytes": uploaded_bytes,

    "reused_files": len(existing_files),

    "upload_seconds": round(
        upload_seconds,
        2
    ),

    "sha256_seconds": round(
        sha_seconds,
        2
    ),

    "disk_free_before_gib": round(

        disk_before.free / GiB,

        2
    ),

    "disk_free_after_gib": round(

        disk_after.free / GiB,

        2
    ),

    "observed_disk_consumption_gib": round(

        disk_consumed / GiB,

        2
    ),

    "physical_hosts": 1,

    "source_data_modified": False,

    "research_profiling_executed": False,

    "previous_experiments_deleted": False,

    "elapsed_seconds": round(

        time.perf_counter() - d4_start,

        2
    )
}

print("\n===== DISTRIBUTED RAW RECOVERY SUMMARY =====")

print("Full dataset: RECOVERED")
print("Raw files: 129/129 PASS")
print("Raw logical bytes:", EXPECTED_BYTES)
print("Full SHA256: 129/129 PASS")
print("HDFS replication: 2")
print("Logical blocks:", len(raw_blocks))

print(

    "Actual block replicas:",

    DISTRIBUTED_RAW_RECOVERY_RESULT[
        "block_replicas"
    ]
)

print("Block distribution: 3/3 DATANODES")
print("Full raw FSCK: HEALTHY")
print("Missing blocks: 0")
print("Corrupt blocks: 0")
print("Under-replicated blocks: 0")
print("Missing replicas: 0")
print("Physical storage budget: PASS")
print("Source data: PRESERVED")
print("Research profiling executed: NO")
print("Previous experiments deleted: NO")

print(

    "Elapsed seconds:",

    DISTRIBUTED_RAW_RECOVERY_RESULT[
        "elapsed_seconds"
    ]
)

print("\n===== DISTRIBUTED CELL 4: PASS =====")