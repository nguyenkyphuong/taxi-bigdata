
"""Persistent research artifact management."""

import os
import re
import json
import uuid
import shutil
import hashlib

from pathlib import Path
from datetime import datetime, timezone


CHUNK_SIZE = 8 * 1024**2

SCHEMA_VERSION = "1.0"

CATEGORY_PATHS = {

    "processed": "data/processed",

    "snapshot": "data/snapshots",

    "features": "data/features",

    "model": "models",

    "report": "reports/artifacts",

    "benchmark": "benchmarks",

    "smoke": "smoke_tests/artifacts"
}


# ==================================================
# HASHING UTILITIES
# ==================================================

def sha256_file(path):

    digest = hashlib.sha256()

    with Path(path).open("rb") as f:

        for chunk in iter(
            lambda: f.read(CHUNK_SIZE),
            b""
        ):

            digest.update(chunk)

    return digest.hexdigest()


def canonical_hash(value):

    payload = json.dumps(

        value,

        sort_keys=True,

        ensure_ascii=False,

        separators=(",", ":"),

        allow_nan=False

    ).encode("utf-8")

    return hashlib.sha256(payload).hexdigest()


# ==================================================
# PATH SAFETY
# ==================================================

def validate_artifact_id(artifact_id):

    if not isinstance(artifact_id, str):

        raise ValueError("Artifact ID must be a string.")

    if not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}",
        artifact_id
    ):

        raise ValueError(
            f"Invalid artifact ID: {artifact_id}"
        )

    return artifact_id


def artifact_path(root, category, artifact_id):

    root = Path(root).resolve()

    validate_artifact_id(artifact_id)

    if category not in CATEGORY_PATHS:

        raise ValueError(
            f"Unsupported artifact category: {category}"
        )

    base = root / CATEGORY_PATHS[category]

    destination = base / artifact_id

    # Reject paths that resolve outside their
    # designated project storage location.

    if destination.resolve() != destination:

        raise ValueError(
            "Symbolic-link artifact paths are not allowed."
        )

    if not destination.is_relative_to(root):

        raise ValueError(
            "Artifact path escapes project root."
        )

    if destination.is_relative_to(root / "data/raw"):

        raise ValueError(
            "Writing to raw data is forbidden."
        )

    return destination


# ==================================================
# FILE INVENTORY
# ==================================================

def inventory_directory(directory):

    directory = Path(directory)

    if directory.is_symlink():

        raise ValueError(
            f"Symbolic link rejected: {directory}"
        )

    if not directory.is_dir():

        raise FileNotFoundError(directory)

    inventory = []

    for path in sorted(directory.rglob("*")):

        if path.is_symlink():

            raise ValueError(
                f"Symbolic link rejected: {path}"
            )

        if path.is_dir():

            continue

        if not path.is_file():

            raise ValueError(
                f"Unsupported file type: {path}"
            )

        before = path.stat()

        digest = sha256_file(path)

        after = path.stat()

        if (
            before.st_size != after.st_size
            or before.st_mtime_ns != after.st_mtime_ns
        ):

            raise RuntimeError(
                f"File changed during hashing: {path}"
            )

        inventory.append({

            "relative_path":

                path.relative_to(directory).as_posix(),

            "size_bytes": after.st_size,

            "sha256": digest
        })

    if not inventory:

        raise ValueError(
            "Empty artifact directories are not accepted."
        )

    return inventory


# ==================================================
# ARTIFACT VERIFICATION
# ==================================================

def verify_payload(directory, expected_inventory):

    actual_inventory = inventory_directory(directory)

    if actual_inventory != expected_inventory:

        expected = {

            item["relative_path"]: item

            for item in expected_inventory
        }

        actual = {

            item["relative_path"]: item

            for item in actual_inventory
        }

        missing = sorted(
            set(expected) - set(actual)
        )

        unexpected = sorted(
            set(actual) - set(expected)
        )

        mismatched = sorted(

            name

            for name in expected.keys() & actual.keys()

            if expected[name] != actual[name]
        )

        raise RuntimeError(

            "Artifact integrity validation failed. "

            f"Missing: {missing}; "

            f"Unexpected: {unexpected}; "

            f"Mismatched: {mismatched}"
        )

    return {

        "status": "PASS",

        "verified_files": len(actual_inventory),

        "verified_bytes": sum(

            item["size_bytes"]

            for item in actual_inventory
        ),

        "artifact_fingerprint":

            canonical_hash(actual_inventory)
    }


def load_artifact_manifest(artifact_dir):

    artifact_dir = Path(artifact_dir)

    manifest_path = (

        artifact_dir / "_artifact_manifest.json"
    )

    if manifest_path.is_symlink():

        raise ValueError(
            "Symbolic-link manifest rejected."
        )

    manifest = json.loads(

        manifest_path.read_text(
            encoding="utf-8"
        )
    )

    if manifest["schema_version"] != SCHEMA_VERSION:

        raise ValueError(
            "Unsupported artifact manifest version."
        )

    if manifest["status"] != "COMMITTED":

        raise RuntimeError(
            "Artifact is not committed."
        )

    # Verify manifest metadata fingerprint.

    recorded_hash = manifest["manifest_sha256"]

    hash_payload = dict(manifest)

    hash_payload.pop("manifest_sha256")

    if canonical_hash(hash_payload) != recorded_hash:

        raise RuntimeError(
            "Manifest integrity validation failed."
        )

    return manifest


def verify_artifact(artifact_dir):

    artifact_dir = Path(artifact_dir)

    manifest = load_artifact_manifest(artifact_dir)

    verification = verify_payload(

        artifact_dir / "payload",

        manifest["files"]
    )

    if verification["verified_files"] != manifest["file_count"]:

        raise RuntimeError(
            "Artifact file count mismatch."
        )

    if verification["verified_bytes"] != manifest["total_bytes"]:

        raise RuntimeError(
            "Artifact byte count mismatch."
        )

    if verification["artifact_fingerprint"] != (

        manifest["artifact_fingerprint"]

    ):

        raise RuntimeError(
            "Artifact fingerprint mismatch."
        )

    return verification


# ==================================================
# PERSIST LOCAL ARTIFACT
# ==================================================

def persist_local_artifact(

    root,

    source_dir,

    category,

    artifact_id,

    provenance

):

    root = Path(root).resolve()

    source = Path(source_dir).resolve()

    destination = artifact_path(

        root,

        category,

        artifact_id
    )

    if not source.is_dir():

        raise FileNotFoundError(source)

    if source.is_relative_to(root / "data/raw"):

        raise ValueError(
            "Raw data is not a research artifact."
        )

    if destination.exists():

        raise FileExistsError(

            f"Artifact already exists: {destination}"
        )

    if (

        destination.is_relative_to(source)

        or source.is_relative_to(destination)

    ):

        raise ValueError(
            "Source and destination paths overlap."
        )

    required_provenance = {

        "task_id",

        "source",

        "configuration_fingerprint",

        "dataset_fingerprint",

        "recovery_metadata"
    }

    if not required_provenance.issubset(provenance):

        raise ValueError(

            "Missing provenance fields: "

            f"{required_provenance - set(provenance)}"
        )

    # Verify that provenance can be serialized.

    canonical_hash(provenance)

    # Calculate source inventory before copying.

    source_inventory = inventory_directory(source)

    total_bytes = sum(

        item["size_bytes"]

        for item in source_inventory
    )

    destination.parent.mkdir(

        parents=True,

        exist_ok=True
    )

    # A staging directory is used to prevent
    # incomplete artifacts from being published.

    staging = destination.parent / (

        f".staging_{artifact_id}_"

        f"{uuid.uuid4().hex}"
    )

    staging.mkdir(exist_ok=False)

    payload = staging / "payload"

    try:

        shutil.copytree(

            source,

            payload,

            symlinks=True
        )

        verification = verify_payload(

            payload,

            source_inventory
        )

        # Detect source modifications during copying.

        if inventory_directory(source) != source_inventory:

            raise RuntimeError(
                "Source changed during persistence."
            )

        manifest = {

            "schema_version": SCHEMA_VERSION,

            "status": "COMMITTED",

            "artifact_id": artifact_id,

            "category": category,

            "created_at": datetime.now(
                timezone.utc
            ).isoformat(),

            "artifact_path":

                destination.relative_to(root).as_posix(),

            "provenance": provenance,

            "file_count": len(source_inventory),

            "total_bytes": total_bytes,

            "files": source_inventory,

            "artifact_fingerprint":

                verification["artifact_fingerprint"]
        }

        manifest["manifest_sha256"] = (

            canonical_hash(manifest)
        )

        manifest_path = (

            staging / "_artifact_manifest.json"
        )

        with manifest_path.open(

            "x",

            encoding="utf-8"

        ) as f:

            json.dump(

                manifest,

                f,

                ensure_ascii=False,

                indent=2,

                allow_nan=False
            )

        # Verify staged manifest and payload.

        verify_artifact(staging)

        # Single-writer policy: no concurrent publishers
        # may use the same artifact ID.

        if destination.exists():

            raise FileExistsError(destination)

        staging.rename(destination)

        # Final read-back verification.

        verify_artifact(destination)

        return {

            "status": "PASS",

            "artifact_path": str(destination),

            "manifest": manifest
        }

    except Exception:

        # Retain incomplete staging data for diagnosis.
        # Never delete existing project artifacts.

        if staging.exists():

            print(

                "Incomplete staging retained:",

                staging
            )

        raise


# ==================================================
# RESTORE ARTIFACT TO LOCAL WORKING STORAGE
# ==================================================

def restore_local_artifact(

    artifact_dir,

    destination

):

    artifact_dir = Path(artifact_dir).resolve()

    destination = Path(destination).resolve()

    manifest = load_artifact_manifest(artifact_dir)

    verification = verify_artifact(artifact_dir)

    if destination.exists():

        raise FileExistsError(destination)

    if destination.is_relative_to(artifact_dir):

        raise ValueError(
            "Restore destination overlaps artifact."
        )

    destination.parent.mkdir(

        parents=True,

        exist_ok=True
    )

    staging = destination.parent / (

        f".restore_{uuid.uuid4().hex}"
    )

    try:

        shutil.copytree(

            artifact_dir / "payload",

            staging,

            symlinks=True
        )

        verify_payload(

            staging,

            manifest["files"]
        )

        if destination.exists():

            raise FileExistsError(destination)

        staging.rename(destination)

        verify_payload(

            destination,

            manifest["files"]
        )

        return {

            "status": "PASS",

            "destination": str(destination),

            "verified_files":

                verification["verified_files"],

            "verified_bytes":

                verification["verified_bytes"],

            "artifact_fingerprint":

                verification["artifact_fingerprint"]
        }

    except Exception:

        if staging.exists():

            print(
                "Incomplete restore retained:",
                staging
            )

        raise
