
"""Configuration-driven HDFS artifact persistence."""

import re
import math
import time
import uuid
import shutil
import hashlib
import tempfile
import subprocess

from pathlib import Path
from urllib.parse import urlsplit

import artifact_manager as am
import config_loader as cl


GiB = 1024**3

ALLOWED_ROOTS = {
    "processed": "/taxi-bigdata/processed",
    "snapshot": "/taxi-bigdata/snapshots",
    "features": "/taxi-bigdata/features",
    "model": "/taxi-bigdata/models",
    "smoke": "/taxi-bigdata/smoke_tests/artifacts"
}


class HDFSArtifactAdapter:

    def __init__(
        self,
        runtime_config,
        policy,
        hadoop_home,
        hadoop_env,
        physical_disk_path="/content"
    ):

        cl.validate_project_config(policy)

        self.policy = policy

        self.runtime_config = runtime_config

        effective = runtime_config[
            "effective_settings"
        ]

        self.hdfs_uri = effective["hdfs_uri"]

        self.replication = effective[
            "hdfs_replication"
        ]

        self.block_size = effective[
            "hdfs_block_size_bytes"
        ]

        self.hadoop_home = Path(hadoop_home)

        self.hadoop_env = dict(hadoop_env)

        self.physical_disk_path = Path(
            physical_disk_path
        ).resolve()

        self.reserve_bytes = int(
            policy["storage"]["minimum_reserve_gib"]
            * GiB
        )

        if (
            runtime_config["policy_fingerprint"]
            != cl.config_fingerprint(policy)
        ):
            raise ValueError("Policy fingerprint mismatch.")

        if self.replication != policy["hdfs"]["replication"]:
            raise ValueError("Replication policy mismatch.")

        parsed = urlsplit(self.hdfs_uri)

        if parsed.scheme != "hdfs" or parsed.port is None:
            raise ValueError("Invalid HDFS URI.")

        self.validate_live_configuration()


    def command(
        self,
        *arguments,
        timeout=3600
    ):

        result = subprocess.run(
            [
                str(self.hadoop_home / "bin/hdfs"),
                *map(str, arguments)
            ],
            env=self.hadoop_env,
            capture_output=True,
            text=True,
            timeout=timeout
        )

        if result.returncode != 0:
            raise RuntimeError(
                f"HDFS command failed: {arguments}\n"
                f"{result.stderr}\n"
                f"{result.stdout}"
            )

        return result.stdout.strip()


    def run_hdfs(self, *arguments, timeout=3600):

        return self.command(
            "dfs",
            "-fs",
            self.hdfs_uri,
            *arguments,
            timeout=timeout
        )


    def validate_live_configuration(self):

        expected = {
            "fs.defaultFS": self.hdfs_uri,
            "dfs.replication": self.replication,
            "dfs.blocksize": self.block_size
        }

        for key, value in expected.items():

            actual = self.command(
                "getconf",
                "-confKey",
                key,
                timeout=30
            )

            if actual != str(value):
                raise RuntimeError(
                    f"Configuration mismatch: {key}; "
                    f"expected={value}; actual={actual}"
                )

        return True


    def validate_path(self, path, category):

        if category not in ALLOWED_ROOTS:
            raise ValueError(
                f"Unsupported category: {category}"
            )

        if not isinstance(path, str):
            raise ValueError("HDFS path must be a string.")

        if path.startswith("hdfs://"):

            parsed = urlsplit(path)

            if parsed.query or parsed.fragment:
                raise ValueError("Invalid HDFS URI.")

            authority = (
                f"{parsed.scheme}://{parsed.netloc}"
            )

            if authority != self.hdfs_uri:
                raise ValueError("Unexpected HDFS authority.")

            path = parsed.path

        if not path.startswith("/"):
            raise ValueError("Absolute path required.")

        segments = path.split("/")[1:]

        if not all(
            re.fullmatch(
                r"[A-Za-z0-9_][A-Za-z0-9_.=-]*",
                segment
            )
            for segment in segments
        ):
            raise ValueError("Invalid path segments.")

        root = ALLOWED_ROOTS[category]

        if not path.startswith(root + "/"):
            raise ValueError("Path outside permitted root.")

        return path


    def exists(self, path, category):

        path = self.validate_path(path, category)

        result = subprocess.run(
            [
                str(self.hadoop_home / "bin/hdfs"),
                "dfs",
                "-fs",
                self.hdfs_uri,
                "-test",
                "-e",
                path
            ],
            env=self.hadoop_env,
            capture_output=True,
            text=True,
            timeout=60
        )

        if result.returncode == 0:
            return True

        if (
            result.returncode == 1
            and not result.stdout.strip()
            and not result.stderr.strip()
        ):
            return False

        raise RuntimeError(
            f"HDFS existence check failed: {path}\n"
            f"{result.stderr}"
        )


    def inventory(self, directory, category):

        directory = self.validate_path(
            directory,
            category
        )

        self.run_hdfs(
            "-test", "-d", directory
        )

        listing = self.run_hdfs(
            "-ls", "-R", directory
        )

        files = {}

        for line in listing.splitlines():

            if not line.startswith("-"):
                continue

            fields = line.split(maxsplit=7)

            if len(fields) != 8:
                raise RuntimeError(
                    f"Unexpected HDFS listing: {line}"
                )

            path = fields[7]

            if not path.startswith(directory + "/"):
                raise RuntimeError(
                    f"Unexpected inventory path: {path}"
                )

            relative = path.removeprefix(
                directory + "/"
            )

            if relative in files:
                raise RuntimeError("Duplicate HDFS file.")

            files[relative] = {
                "size_bytes": int(fields[4]),
                "replication": int(fields[1])
            }

        if not files:
            raise ValueError("Empty artifact.")

        return {
            "files": files,
            "file_count": len(files),
            "total_bytes": sum(
                item["size_bytes"]
                for item in files.values()
            )
        }


    def ensure_capacity(
        self,
        logical_bytes,
        staging_bytes=0,
        cache_allowance_bytes=0
    ):

        plan = cl.estimate_storage_requirement(
            self.policy,
            logical_bytes=logical_bytes,
            replication=self.replication,
            staging_bytes=staging_bytes,
            cache_allowance_bytes=cache_allowance_bytes
        )

        free_bytes = shutil.disk_usage(
            self.physical_disk_path
        ).free

        if free_bytes < plan["required_free_bytes"]:
            raise RuntimeError(
                "Insufficient physical storage."
            )

        return {
            **plan,
            "available_physical_bytes": free_bytes,
            "status": "PASS"
        }


    @staticmethod
    def local_inventory(directory):

        directory = Path(directory)

        result = {}

        for path in sorted(directory.rglob("*")):

            if path.is_symlink():
                raise ValueError("Unexpected symbolic link.")

            if path.is_file():

                result[
                    path.relative_to(directory).as_posix()
                ] = {
                    "size_bytes": path.stat().st_size,
                    "sha256": am.sha256_file(path)
                }

        return result


    def native_sha256(self, path, timeout=3600):
        """Stream HDFS content with an enforced read deadline."""

        import os
        import selectors

        digest = hashlib.sha256()
        total_bytes = 0

        command = [
            str(self.hadoop_home / "bin/hdfs"),
            "dfs",
            "-fs",
            self.hdfs_uri,
            "-cat",
            path
        ]

        deadline = time.monotonic() + timeout

        with tempfile.TemporaryFile() as stderr:

            process = subprocess.Popen(
                command,
                env=self.hadoop_env,
                stdout=subprocess.PIPE,
                stderr=stderr,
                bufsize=0
            )

            try:

                with selectors.DefaultSelector() as selector:

                    selector.register(
                        process.stdout,
                        selectors.EVENT_READ
                    )

                    while True:

                        remaining = deadline - time.monotonic()

                        if remaining <= 0:
                            raise TimeoutError(
                                "Native HDFS read deadline exceeded."
                            )

                        ready = selector.select(
                            timeout=remaining
                        )

                        if not ready:
                            raise TimeoutError(
                                "Native HDFS stream timed out."
                            )

                        chunk = os.read(
                            process.stdout.fileno(),
                            8 * 1024**2
                        )

                        if not chunk:
                            break

                        digest.update(chunk)
                        total_bytes += len(chunk)

                remaining = deadline - time.monotonic()

                if remaining <= 0:
                    raise TimeoutError(
                        "Native HDFS deadline exceeded."
                    )

                code = process.wait(timeout=remaining)

                if code != 0:

                    stderr.seek(0)

                    raise RuntimeError(
                        stderr.read().decode(
                            errors="replace"
                        )
                    )

            finally:

                if process.poll() is None:
                    process.kill()
                    process.wait()

                process.stdout.close()

        return {
            "size_bytes": total_bytes,
            "sha256": digest.hexdigest()
        }


    def webhdfs_sha256(self, path, timeout=120):
        """Read through WebHDFS without loading whole files."""

        import getpass
        import ipaddress
        import urllib.request
        import urllib.parse

        def validate_local_http_url(url):

            parsed = urllib.parse.urlsplit(url)

            if parsed.scheme != "http":
                raise ValueError("Unexpected WebHDFS scheme.")

            if parsed.username or parsed.password:
                raise ValueError("Unexpected URL credentials.")

            if parsed.hostname is None:
                raise ValueError("Missing WebHDFS hostname.")

            try:

                is_loopback = ipaddress.ip_address(
                    parsed.hostname
                ).is_loopback

            except ValueError:

                is_loopback = (
                    parsed.hostname == "localhost"
                )

            if not is_loopback:
                raise ValueError(
                    "Non-loopback WebHDFS endpoint rejected."
                )

            return url

        class LocalRedirectHandler(
            urllib.request.HTTPRedirectHandler
        ):

            def redirect_request(
                self, req, fp, code, msg,
                headers, newurl
            ):

                validate_local_http_url(newurl)

                return super().redirect_request(
                    req, fp, code, msg,
                    headers, newurl
                )

        # Resolve the actual NameNode HTTP endpoint once.

        if not hasattr(self, "_webhdfs_base_url"):

            address = self.command(
                "getconf",
                "-confKey",
                "dfs.namenode.http-address",
                timeout=30
            )

            base_url = "http://" + address

            validate_local_http_url(base_url)

            self._webhdfs_base_url = base_url

            self._webhdfs_opener = (
                urllib.request.build_opener(
                    urllib.request.ProxyHandler({}),
                    LocalRedirectHandler()
                )
            )

        query = urllib.parse.urlencode({
            "op": "OPEN",
            "user.name": getpass.getuser()
        })

        url = (
            self._webhdfs_base_url
            + "/webhdfs/v1"
            + urllib.parse.quote(path, safe="/")
            + "?"
            + query
        )

        digest = hashlib.sha256()
        total_bytes = 0

        deadline = time.monotonic() + timeout

        with self._webhdfs_opener.open(
            url,
            timeout=min(10, timeout)
        ) as response:

            validate_local_http_url(
                response.geturl()
            )

            while True:

                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "WebHDFS read deadline exceeded."
                    )

                chunk = response.read(8 * 1024**2)

                if not chunk:
                    break

                digest.update(chunk)
                total_bytes += len(chunk)

        return {
            "size_bytes": total_bytes,
            "sha256": digest.hexdigest()
        }


    def checksum(self, path):
        """Prefer WebHDFS; fallback only on transport failure."""

        import urllib.error
        import http.client
        import socket

        if not hasattr(self, "checksum_statistics"):

            self.checksum_statistics = {
                "webhdfs_success": 0,
                "native_fallback_success": 0,
                "transport_failures": 0
            }

        try:

            result = self.webhdfs_sha256(path)

        except urllib.error.HTTPError as error:

            # Do not hide permission errors, missing files
            # or arbitrary server-side failures.

            if error.code not in {502, 503, 504}:
                raise

        except urllib.error.URLError as error:

            if not isinstance(
                error.reason,
                (
                    ConnectionError,
                    TimeoutError,
                    socket.timeout
                )
            ):
                raise

        except (
            ConnectionError,
            TimeoutError,
            http.client.IncompleteRead,
            http.client.RemoteDisconnected
        ):

            pass

        else:

            self.checksum_statistics[
                "webhdfs_success"
            ] += 1

            return result

        self.checksum_statistics[
            "transport_failures"
        ] += 1

        result = self.native_sha256(path)

        self.checksum_statistics[
            "native_fallback_success"
        ] += 1

        return result


    def verify_content(
        self,
        directory,
        category,
        expected_inventory
    ):

        directory = self.validate_path(
            directory, category
        )

        current = self.inventory(
            directory, category
        )["files"]

        if set(current) != set(expected_inventory):
            raise RuntimeError(
                "Artifact file inventory mismatch."
            )

        for relative, expected in expected_inventory.items():

            metadata = current[relative]

            if metadata["size_bytes"] != expected["size_bytes"]:
                raise RuntimeError("File size mismatch.")

            if metadata["replication"] != self.replication:
                raise RuntimeError("Replication mismatch.")

            actual = self.checksum(
                directory + "/" + relative
            )

            if actual != expected:
                raise RuntimeError(
                    f"Artifact SHA256 mismatch: {relative}"
                )

        return len(current)


    def verify_replication(
        self,
        directory,
        category,
        timeout=180
    ):

        directory = self.validate_path(
            directory,
            category
        )

        inventory = self.inventory(
            directory, category
        )["files"]

        expected_blocks = sum(
            math.ceil(
                item["size_bytes"] / self.block_size
            )
            for item in inventory.values()
        )

        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:

            report = self.command(
                "fsck",
                directory,
                "-files",
                "-blocks",
                "-locations",
                timeout=120
            )

            lines = [
                line
                for line in report.splitlines()
                if re.search(r"Live_repl=\d+", line)
            ]

            valid = (
                "Status: HEALTHY" in report
                and len(lines) == expected_blocks
            )

            for line in lines:

                count = int(
                    re.search(
                        r"Live_repl=(\d+)", line
                    ).group(1)
                )

                endpoints = set(
                    re.findall(
                        r"DatanodeInfoWithStorage\[([^,]+),",
                        line
                    )
                )

                if (
                    count != self.replication
                    or len(endpoints) != self.replication
                ):
                    valid = False

            if valid:

                return {
                    "status": "HEALTHY",
                    "logical_blocks": expected_blocks,
                    "actual_replicas": (
                        expected_blocks * self.replication
                    )
                }

            time.sleep(5)

        raise RuntimeError(
            "Artifact replication verification timeout."
        )


    def export(
        self,
        hdfs_source,
        category,
        local_destination
    ):

        self.validate_live_configuration()

        source = self.validate_path(
            hdfs_source, category
        )

        destination = Path(
            local_destination
        ).resolve()

        if not destination.is_relative_to(
            Path(tempfile.gettempdir()).resolve()
        ):
            raise ValueError(
                "Export destination must be temporary."
            )

        if destination.exists():
            raise FileExistsError(destination)

        source_info = self.inventory(source, category)

        self.ensure_capacity(
            logical_bytes=0,
            staging_bytes=source_info["total_bytes"]
        )

        self.run_hdfs(
            "-get", source, destination
        )

        exported = self.local_inventory(destination)

        self.verify_content(
            source,
            category,
            exported
        )

        return exported


    def persist(
        self,
        root,
        hdfs_source,
        category,
        artifact_id,
        provenance
    ):

        destination = am.artifact_path(
            root, category, artifact_id
        )

        if destination.exists():
            raise FileExistsError(destination)

        with tempfile.TemporaryDirectory(
            prefix="taxi_artifact_export_"
        ) as temp:

            local_payload = Path(temp) / "payload"

            exported = self.export(
                hdfs_source,
                category,
                local_payload
            )

            am.persist_local_artifact(
                root=root,
                source_dir=local_payload,
                category=category,
                artifact_id=artifact_id,
                provenance=provenance
            )

            am.verify_artifact(destination)

            if self.local_inventory(
                destination / "payload"
            ) != exported:

                raise RuntimeError(
                    "Persistent payload mismatch."
                )

        return {
            "status": "PASS",
            "artifact_path": str(destination),
            "verified_files": len(exported)
        }


    def restore(
        self,
        artifact_dir,
        hdfs_destination,
        category
    ):

        self.validate_live_configuration()

        destination = self.validate_path(
            hdfs_destination, category
        )

        artifact_dir = Path(artifact_dir).resolve()

        manifest = am.load_artifact_manifest(
            artifact_dir
        )

        if manifest["category"] != category:
            raise ValueError("Artifact category mismatch.")

        am.verify_artifact(artifact_dir)

        if self.exists(destination, category):
            raise FileExistsError(destination)

        required_bytes = manifest["total_bytes"]

        self.ensure_capacity(
            logical_bytes=required_bytes,
            staging_bytes=required_bytes,
            cache_allowance_bytes=required_bytes
        )

        parent = destination.rsplit("/", 1)[0]

        staging = (
            parent + "/staging_" + uuid.uuid4().hex
        )

        self.validate_path(staging, category)

        self.run_hdfs("-mkdir", "-p", parent)

        with tempfile.TemporaryDirectory(
            prefix="taxi_artifact_restore_"
        ) as temp:

            payload = Path(temp) / "payload"

            am.restore_local_artifact(
                artifact_dir,
                payload
            )

            expected = self.local_inventory(payload)

            if self.exists(staging, category):
                raise FileExistsError(staging)

            self.run_hdfs(
                "-put",
                payload,
                staging
            )

            # Verify content and actual replication
            # before publishing the destination.

            self.verify_content(
                staging,
                category,
                expected
            )

            replica_result = self.verify_replication(
                staging,
                category
            )

            if self.exists(destination, category):
                raise FileExistsError(destination)

            self.run_hdfs(
                "-mv",
                staging,
                destination
            )

            verified_files = self.verify_content(
                destination,
                category,
                expected
            )

            final_replication = self.verify_replication(
                destination,
                category
            )

        return {
            "status": "PASS",
            "hdfs_destination": destination,
            "verified_files": verified_files,
            "verified_bytes": required_bytes,
            "staged_replication": replica_result,
            "final_replication": final_replication,
            "hdfs_uri": self.hdfs_uri
        }
