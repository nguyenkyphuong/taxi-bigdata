
# BOOTSTRAP CELL 2 — SOFTWARE INSTALLATION
# Persistent Hadoop installer cache

import os
import sys
import re
import time
import shutil
import hashlib
import subprocess
import importlib
import importlib.util

from pathlib import Path
from importlib.metadata import version, PackageNotFoundError

start = time.perf_counter()

# ==================================================
# 1. SOFTWARE VERSIONS & CACHE CONFIGURATION
# ==================================================

HADOOP_VERSION = "3.4.1"
SPARK_VERSION = "4.0.4"

EXPECTED_HADOOP_SHA512 = (
    "09cda6943625bc8e4307deca7a4df76d676a51aca1"
    "b9a0171938b793521dfe1ab5970fdb9a490bab34c"
    "12a2230ffdaed2992bad16458169ac51b281be1ab6741"
)

EXPECTED_ARCHIVE_BYTES = 974_002_355

HADOOP_HOME = Path(f"/opt/hadoop-{HADOOP_VERSION}")

HADOOP_JAVA_HOME = Path(
    "/usr/lib/jvm/java-11-openjdk-amd64"
)

SPARK_JAVA_HOME = Path(
    "/usr/lib/jvm/java-17-openjdk-amd64"
)

HADOOP_ARCHIVE = Path(
    f"/tmp/hadoop-{HADOOP_VERSION}.tar.gz"
)

HADOOP_CACHE_ARCHIVE = (
    ROOT / "cache" / HADOOP_ARCHIVE.name
)

BASE_URL = (
    "https://archive.apache.org/dist/hadoop/common/"
    f"hadoop-{HADOOP_VERSION}"
)

assert ROOT.is_dir()

assert isinstance(PROTECTED_HASHES, dict), (
    "Protected file registry is invalid."
)

assert str(MANIFEST_PATH) in PROTECTED_HASHES, (
    "Data manifest is not protected."
)

assert re.fullmatch(
    r"[a-f0-9]{128}",
    EXPECTED_HADOOP_SHA512
)

# ==================================================
# 2. COMMAND HELPERS
# ==================================================

def run(cmd, env=None):

    return subprocess.run(
        [str(x) for x in cmd],
        env=env,
        check=True
    )


def output(cmd, env=None, timeout=120):

    result = subprocess.run(
        [str(x) for x in cmd],
        capture_output=True,
        text=True,
        env=env,
        timeout=timeout
    )

    if result.returncode != 0:

        print(result.stdout)
        print(result.stderr)

        raise RuntimeError(
            f"Command failed: {cmd}"
        )

    return (
        result.stdout + result.stderr
    ).strip()


def command_ok(cmd, env=None):

    try:

        result = subprocess.run(
            [str(x) for x in cmd],
            capture_output=True,
            text=True,
            env=env,
            timeout=30
        )

        return result.returncode == 0

    except (OSError, subprocess.TimeoutExpired):

        return False


def package_installed(package):

    try:

        return output([
            "dpkg-query",
            "-W",
            "-f=${Status}",
            package
        ]) == "install ok installed"

    except RuntimeError:

        return False


def file_digest(path, algorithm="sha512"):

    digest = hashlib.new(algorithm)

    with open(path, "rb") as f:

        for chunk in iter(
            lambda: f.read(8 * 1024**2),
            b""
        ):

            digest.update(chunk)

    return digest.hexdigest()


def valid_hadoop_archive(path):

    path = Path(path)

    if not path.is_file():
        return False

    if path.stat().st_size != EXPECTED_ARCHIVE_BYTES:
        return False

    return (
        file_digest(path)
        == EXPECTED_HADOOP_SHA512
    )

# ==================================================
# 3. INSTALL JAVA & UTILITIES
# ==================================================

print("===== 1. JAVA & UTILITIES =====")

section_start = time.perf_counter()

required_packages = []

if not command_ok([
    HADOOP_JAVA_HOME / "bin/java",
    "-version"
]):

    required_packages.append(
        "openjdk-11-jdk-headless"
    )

if not command_ok([
    SPARK_JAVA_HOME / "bin/java",
    "-version"
]):

    required_packages.append(
        "openjdk-17-jdk-headless"
    )

for package in [
    "curl",
    "openssh-server",
    "rsync"
]:

    if not package_installed(package):

        required_packages.append(package)

if required_packages:

    print(
        "Installing:",
        required_packages,
        flush=True
    )

    run(["apt-get", "update", "-qq"])

    run([
        "apt-get", "install", "-y", "-qq",
        *required_packages
    ])

else:

    print("All required packages installed — SKIP")

java11_info = output([
    HADOOP_JAVA_HOME / "bin/java",
    "-version"
])

java17_info = output([
    SPARK_JAVA_HOME / "bin/java",
    "-version"
])

print("\nJava 11:")
print(java11_info)

print("\nJava 17:")
print(java17_info)

assert 'version "11.' in java11_info
assert 'version "17.' in java17_info

print("Both Java environments: PASS")

java_seconds = time.perf_counter() - section_start

print(f"Java elapsed: {java_seconds:.2f}s")

# ==================================================
# 4. HADOOP SOFTWARE ENVIRONMENT
# ==================================================

os.environ["JAVA_HOME"] = str(
    HADOOP_JAVA_HOME
)

os.environ["HADOOP_HOME"] = str(
    HADOOP_HOME
)

os.environ["HADOOP_CONF_DIR"] = str(
    HADOOP_HOME / "etc/hadoop"
)

path_entries = [
    str(HADOOP_JAVA_HOME / "bin"),
    str(HADOOP_HOME / "bin"),
    str(HADOOP_HOME / "sbin")
]

os.environ["PATH"] = ":".join(
    dict.fromkeys(
        path_entries + os.environ["PATH"].split(":")
    )
)

hadoop_env = os.environ.copy()

# ==================================================
# 5. INSTALL HADOOP WITH CACHE SUPPORT
# ==================================================

print("\n===== 2. HADOOP INSTALLATION =====")

section_start = time.perf_counter()

hadoop_bin = HADOOP_HOME / "bin/hadoop"

INSTALL_SOURCE = None

archive_seconds = 0.0
checksum_seconds = 0.0
extract_seconds = 0.0

if command_ok(
    [hadoop_bin, "version"],
    env=hadoop_env
):

    hadoop_info = output(
        [hadoop_bin, "version"],
        env=hadoop_env
    )

    assert re.search(
        rf"^Hadoop {re.escape(HADOOP_VERSION)}\s*$",
        hadoop_info,
        flags=re.MULTILINE
    )

    INSTALL_SOURCE = "ALREADY_INSTALLED"

    print("Correct Hadoop version installed — SKIP")

else:

    # Never overwrite an existing Hadoop installation.

    if HADOOP_HOME.exists():

        raise RuntimeError(
            f"Incomplete or invalid Hadoop installation: "
            f"{HADOOP_HOME}. Inspect before replacing."
        )

    archive_start = time.perf_counter()

    # ----------------------------------------------
    # Priority 1: Existing local archive
    # ----------------------------------------------

    if valid_hadoop_archive(HADOOP_ARCHIVE):

        INSTALL_SOURCE = "LOCAL_ARCHIVE"

        print("Verified local archive — REUSE")

    # ----------------------------------------------
    # Priority 2: Persistent Google Drive cache
    # ----------------------------------------------

    elif HADOOP_CACHE_ARCHIVE.is_file():

        print("Google Drive installer cache found.")

        partial_path = HADOOP_ARCHIVE.with_suffix(
            ".gz.partial"
        )

        assert not partial_path.exists(), (
            f"Previous partial archive exists: "
            f"{partial_path}. Inspect before proceeding."
        )

        if (
            HADOOP_CACHE_ARCHIVE.stat().st_size
            == EXPECTED_ARCHIVE_BYTES
        ):

            print(
                "Copying cache to local disk...",
                flush=True
            )

            with (
                open(HADOOP_CACHE_ARCHIVE, "rb") as src,
                open(partial_path, "xb") as dst
            ):

                shutil.copyfileobj(
                    src,
                    dst,
                    length=8 * 1024**2
                )

            verify_start = time.perf_counter()

            cache_valid = valid_hadoop_archive(
                partial_path
            )

            checksum_seconds += (
                time.perf_counter() - verify_start
            )

            if cache_valid:

                os.replace(
                    partial_path,
                    HADOOP_ARCHIVE
                )

                INSTALL_SOURCE = "GOOGLE_DRIVE_CACHE"

                print("Google Drive cache SHA512: PASS")

            else:

                # Only delete the temporary local copy.
                # Never modify the persistent cache.

                partial_path.unlink()

                print(
                    "WARNING: Invalid cached archive. "
                    "Persistent cache preserved."
                )

        else:

            print(
                "WARNING: Cache size mismatch. "
                "Persistent cache preserved."
            )

    # ----------------------------------------------
    # Priority 3: Download from Apache Archive
    # ----------------------------------------------

    if INSTALL_SOURCE is None:

        print(
            "No valid local or Drive cache. "
            "Downloading from Apache Archive...",
            flush=True
        )

        download_path = HADOOP_ARCHIVE.with_suffix(
            ".gz.download"
        )

        run([
            "curl",
            "-fL",
            "--retry", "3",
            "-o", download_path,
            f"{BASE_URL}/{HADOOP_ARCHIVE.name}"
        ])

        verify_start = time.perf_counter()

        assert valid_hadoop_archive(download_path), (
            "Downloaded Hadoop archive failed "
            "size or SHA512 validation."
        )

        checksum_seconds += (
            time.perf_counter() - verify_start
        )

        os.replace(
            download_path,
            HADOOP_ARCHIVE
        )

        INSTALL_SOURCE = "APACHE_ARCHIVE"

    archive_seconds = (
        time.perf_counter() - archive_start
    )

    print("Installer source:", INSTALL_SOURCE)
    print("Hadoop archive integrity: PASS")

    # ----------------------------------------------
    # Extract verified archive
    # ----------------------------------------------

    extract_start = time.perf_counter()

    print("Extracting Hadoop...", flush=True)

    run([
        "tar",
        "-xzf",
        HADOOP_ARCHIVE,
        "-C", "/opt"
    ])

    extract_seconds = (
        time.perf_counter() - extract_start
    )

hadoop_info = output(
    [hadoop_bin, "version"],
    env=hadoop_env
)

print(hadoop_info)

assert re.search(
    rf"^Hadoop {re.escape(HADOOP_VERSION)}\s*$",
    hadoop_info,
    flags=re.MULTILINE
)

hadoop_seconds = (
    time.perf_counter() - section_start
)

print("Hadoop version: PASS")
print("Installation source:", INSTALL_SOURCE)

print(
    f"Archive acquisition and validation: "
    f"{archive_seconds:.2f}s"
)

print(
    f"Cache/download checksum verification: "
    f"{checksum_seconds:.2f}s"
)

print(f"Extraction: {extract_seconds:.2f}s")
print(f"Hadoop total: {hadoop_seconds:.2f}s")

# ==================================================
# 6. INSTALL PYSPARK
# ==================================================

print("\n===== 3. PYSPARK INSTALLATION =====")

section_start = time.perf_counter()

try:

    installed_version = version("pyspark")

except PackageNotFoundError:

    installed_version = None

print("Previously installed:", installed_version)

if installed_version == SPARK_VERSION:

    print("Correct PySpark version installed — SKIP")

else:

    assert "pyspark" not in sys.modules, (
        "PySpark is already imported. "
        "Do not replace an active installation."
    )

    run([
        sys.executable,
        "-m", "pip",
        "install", "--quiet",
        f"pyspark=={SPARK_VERSION}"
    ])

importlib.invalidate_caches()

assert version("pyspark") == SPARK_VERSION

pyspark_spec = importlib.util.find_spec(
    "pyspark"
)

assert pyspark_spec is not None
assert pyspark_spec.origin is not None

SPARK_HOME = Path(
    pyspark_spec.origin
).parent

SPARK_SUBMIT = (
    SPARK_HOME / "bin/spark-submit"
)

assert SPARK_SUBMIT.is_file()

print("PySpark:", version("pyspark"))
print("SPARK_HOME:", SPARK_HOME)

pyspark_seconds = (
    time.perf_counter() - section_start
)

print(
    f"PySpark elapsed: "
    f"{pyspark_seconds:.2f}s"
)

# ==================================================
# 7. SEPARATE SPARK JAVA ENVIRONMENT
# ==================================================

spark_env = hadoop_env.copy()

spark_env["JAVA_HOME"] = str(
    SPARK_JAVA_HOME
)

spark_env["SPARK_HOME"] = str(
    SPARK_HOME
)

spark_env["PYSPARK_PYTHON"] = sys.executable

spark_env["PYSPARK_DRIVER_PYTHON"] = (
    sys.executable
)

spark_env["SPARK_LOCAL_IP"] = "127.0.0.1"

spark_env["PATH"] = (
    f"{SPARK_JAVA_HOME}/bin:"
    f"{SPARK_HOME}/bin:"
    + os.environ["PATH"]
)

print("\n===== 4. SPARK JVM VALIDATION =====")

spark_info = output(
    [SPARK_SUBMIT, "--version"],
    env=spark_env
)

print(spark_info)

assert re.search(
    rf"\bversion\s+{re.escape(SPARK_VERSION)}\b",
    spark_info
)

# ==================================================
# 8. VALIDATE BUNDLED LIBRARIES
# ==================================================

print("\n===== 5. BUNDLED LIBRARIES =====")

jar_dir = SPARK_HOME / "jars"

required_jars = [
    "hadoop-client-api-3.4.1.jar",
    "hadoop-client-runtime-3.4.1.jar",
    "hive-metastore-2.3.10.jar",
    "hive-exec-2.3.10-core.jar",
    "derby-10.16.1.1.jar"
]

for jar_name in required_jars:

    assert (
        jar_dir / jar_name
    ).is_file(), f"Missing library: {jar_name}"

    print(f"{jar_name}: PASS")

assert os.environ["JAVA_HOME"] == str(
    HADOOP_JAVA_HOME
)

print(
    "\nHadoop JAVA_HOME:",
    hadoop_env["JAVA_HOME"]
)

print(
    "Spark JAVA_HOME:",
    spark_env["JAVA_HOME"]
)

# ==================================================
# 9. VERIFY PROJECT EVIDENCE INTEGRITY
# ==================================================

print("\n===== 6. PROJECT EVIDENCE PROTECTION =====")

verified_files = 0

for filename, expected_hash in PROTECTED_HASHES.items():

    path = Path(filename)

    assert path.is_file(), (
        f"Protected file missing: {path}"
    )

    assert protected_file_sha256(path) == expected_hash, (
        f"Protected file changed: {path}"
    )

    verified_files += 1

    print(f"{path.relative_to(ROOT)}: PASS")

assert verified_files == len(PROTECTED_HASHES)

print(
    f"Protected files unchanged: "
    f"{verified_files}/{len(PROTECTED_HASHES)}"
)

print("Historical evidence: PRESERVED")

# ==================================================
# 10. SUMMARY — MEMORY ONLY
# ==================================================

SOFTWARE_INSTALLATION_RESULT = {

    "status": "PASS",

    "hadoop_version": HADOOP_VERSION,

    "spark_version": SPARK_VERSION,

    "hadoop_install_source": INSTALL_SOURCE,

    "java_seconds": round(java_seconds, 2),

    "hadoop_seconds": round(hadoop_seconds, 2),

    "archive_seconds": round(archive_seconds, 2),

    "checksum_seconds": round(checksum_seconds, 2),

    "extract_seconds": round(extract_seconds, 2),

    "pyspark_seconds": round(pyspark_seconds, 2),

    "total_seconds": round(
        time.perf_counter() - start,
        2
    )
}

print("\n===== INSTALLATION SUMMARY =====")

print("Java 11: PASS")
print("Java 17: PASS")
print(f"Hadoop {HADOOP_VERSION}: PASS")
print(f"PySpark {SPARK_VERSION}: PASS")
print("Spark JVM: PASS")
print("Bundled libraries: PASS")
print("Separate Java environments: PASS")

print("Hadoop installation source:", INSTALL_SOURCE)

print(
    "Persistent cache available:",
    HADOOP_CACHE_ARCHIVE.is_file()
)

print("Historical evidence: PRESERVED")
print("Research checkpoint dependency: NONE")
print("New research files created: 0")

print(
    f"Elapsed time: "
    f"{SOFTWARE_INSTALLATION_RESULT['total_seconds']:.2f}s"
)

print("\n===== BOOTSTRAP CELL 2: PASS =====")
