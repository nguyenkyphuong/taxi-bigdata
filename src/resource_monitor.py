
"""Resource monitoring for the Taxi Big Data distributed runtime."""

import os
import re
import json
import time
import shutil
import threading
import statistics
import urllib.request

import psutil

from pathlib import Path

GiB = 1024**3


def resource_snapshot(disk_path="/content"):

    memory = psutil.virtual_memory()
    disk = shutil.disk_usage(disk_path)

    return {
        "timestamp_epoch": time.time(),
        "monotonic_seconds": time.monotonic(),
        "cpu_percent": psutil.cpu_percent(interval=None),
        "ram_total_bytes": memory.total,
        "ram_available_bytes": memory.available,
        "ram_used_bytes": memory.total - memory.available,
        "ram_used_percent": memory.percent,
        "disk_total_bytes": disk.total,
        "disk_used_bytes": disk.used,
        "disk_free_bytes": disk.free
    }


def spark_jvm_snapshot(spark):

    runtime = spark.sparkContext._jvm.java.lang.Runtime.getRuntime()

    return {
        "scope": "DRIVER_JVM_ONLY",
        "heap_committed_bytes": int(runtime.totalMemory()),
        "heap_free_bytes": int(runtime.freeMemory()),
        "heap_max_bytes": int(runtime.maxMemory()),
        "heap_used_bytes": int(
            runtime.totalMemory() - runtime.freeMemory()
        )
    }


class ResourceMonitor:

    def __init__(
        self,
        interval_seconds=1.0,
        disk_path="/content",
        resource_manager_url=None,
        daemon_pids=None,
        application_id=None
    ):

        if interval_seconds < 0.25:
            raise ValueError(
                "Sampling interval must be at least 0.25 seconds."
            )

        self.interval_seconds = float(interval_seconds)
        self.disk_path = str(disk_path)

        if resource_manager_url:
            resource_manager_url = resource_manager_url.rstrip("/")

        self.resource_manager_url = resource_manager_url

        self.daemon_pids = dict(daemon_pids or {})

        self.application_id = application_id

        self.samples = []
        self.errors = []

        self._thread = None
        self._stop_event = threading.Event()

        self._process_cache = {}

        self._lock = threading.Lock()

        self._http_opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({})
        )

        self.started_at = None
        self.stopped_at = None

        self._daemon_creation_times = {}

        for name, pid in self.daemon_pids.items():

            process = psutil.Process(pid)

            self._daemon_creation_times[name] = (
                process.create_time()
            )


    def set_application_id(self, application_id):

        if not re.fullmatch(
            r"application_\d+_\d+",
            application_id
        ):
            raise ValueError("Invalid YARN application ID.")

        with self._lock:

            if (
                self.application_id is not None
                and self.application_id != application_id
            ):
                raise ValueError(
                    "Monitor is already bound to another application."
                )

            self.application_id = application_id


    def _get_json(self, path):

        with self._http_opener.open(
            self.resource_manager_url + path,
            timeout=3
        ) as response:

            return json.load(response)


    def _yarn_snapshot(self):

        if self.resource_manager_url is None:
            return None

        metrics = self._get_json(
            "/ws/v1/cluster/metrics"
        )["clusterMetrics"]

        result = {
            "total_memory_mb": int(metrics["totalMB"]),
            "allocated_memory_mb": int(metrics["allocatedMB"]),
            "available_memory_mb": int(metrics["availableMB"]),
            "total_vcores": int(metrics["totalVirtualCores"]),
            "allocated_vcores": int(
                metrics["allocatedVirtualCores"]
            ),
            "allocated_containers": int(
                metrics["containersAllocated"]
            ),
            "pending_containers": int(
                metrics["containersPending"]
            ),
            "running_applications": int(metrics["appsRunning"]),
            "active_nodes": int(metrics["activeNodes"])
        }

        with self._lock:
            application_id = self.application_id

        if application_id:

            app = self._get_json(
                "/ws/v1/cluster/apps/" + application_id
            )["app"]

            result["application"] = {
                "application_id": application_id,
                "state": app.get("state"),
                "allocated_memory_mb": app.get("allocatedMB"),
                "allocated_vcores": app.get("allocatedVCores"),
                "running_containers": app.get("runningContainers")
            }

        return result


    def _process_snapshot(self, pid):

        process = psutil.Process(pid)

        identity = (
            pid,
            process.create_time()
        )

        if identity not in self._process_cache:

            self._process_cache[identity] = process

            process.cpu_percent(interval=None)

            cpu_percent = None

        else:

            process = self._process_cache[identity]

            cpu_percent = process.cpu_percent(
                interval=None
            )

        memory = process.memory_info()

        return {
            "pid": pid,
            "creation_time": identity[1],
            "cpu_percent": cpu_percent,
            "rss_bytes": memory.rss,
            "threads": process.num_threads()
        }


    def _daemon_snapshot(self):

        results = {}

        for name, pid in self.daemon_pids.items():

            try:

                sample = self._process_snapshot(pid)

                if sample["creation_time"] != (
                    self._daemon_creation_times[name]
                ):
                    raise RuntimeError(
                        f"Daemon PID reused: {name}"
                    )

                results[name] = sample

            except (
                psutil.NoSuchProcess,
                psutil.AccessDenied,
                RuntimeError
            ) as error:

                results[name] = {
                    "pid": pid,
                    "error": repr(error)
                }

        return results


    def _container_snapshot(self):

        with self._lock:
            application_id = self.application_id

        if application_id is None:

            return {
                "application_id": None,
                "containers": {}
            }

        suffix = application_id.removeprefix(
            "application_"
        )

        pattern = re.compile(
            rf"container_(?:e\d+_)?"
            rf"{re.escape(suffix)}_\d+_\d+"
        )

        containers = {}

        for process in psutil.process_iter(
            ["pid", "cmdline"]
        ):

            try:

                environment = process.environ()

                container_id = environment.get(
                    "CONTAINER_ID", ""
                )

                if not pattern.fullmatch(container_id):
                    continue

                snapshot = self._process_snapshot(
                    process.pid
                )

                command = process.info["cmdline"] or []

                is_executor = any(
                    arg.endswith(
                        "CoarseGrainedExecutorBackend"
                    )
                    for arg in command
                )

                is_am = any(
                    arg.endswith(
                        "org.apache.spark.deploy.yarn.ExecutorLauncher"
                    )
                    or arg.endswith(
                        "org.apache.spark.deploy.yarn.ApplicationMaster"
                    )
                    for arg in command
                )

                container = containers.setdefault(
                    container_id,
                    {
                        "process_count": 0,
                        "rss_bytes_sum": 0,
                        "cpu_percent_sum": 0.0,
                        "cpu_observed_processes": 0,
                        "executor_jvm_observed": False,
                        "application_master_observed": False
                    }
                )

                container["process_count"] += 1

                container["rss_bytes_sum"] += (
                    snapshot["rss_bytes"]
                )

                if snapshot["cpu_percent"] is not None:

                    container["cpu_percent_sum"] += (
                        snapshot["cpu_percent"]
                    )

                    container[
                        "cpu_observed_processes"
                    ] += 1

                container["executor_jvm_observed"] |= (
                    is_executor
                )

                container["application_master_observed"] |= (
                    is_am
                )

            except (
                psutil.NoSuchProcess,
                psutil.AccessDenied,
                psutil.ZombieProcess
            ):
                continue

        return {
            "application_id": application_id,
            "containers": containers
        }


    def _sample_loop(self):

        while not self._stop_event.is_set():

            started = time.monotonic()

            sample = {
                "physical": resource_snapshot(
                    self.disk_path
                ),
                "yarn": None,
                "daemons": {},
                "container_observations": {}
            }

            for name, operation in [
                ("yarn", self._yarn_snapshot),
                ("daemons", self._daemon_snapshot),
                (
                    "container_observations",
                    self._container_snapshot
                )
            ]:

                try:

                    sample[name] = operation()

                except Exception as error:

                    self.errors.append({
                        "timestamp": time.time(),
                        "component": name,
                        "error": repr(error)
                    })

            sample["sampling_duration_seconds"] = (
                time.monotonic() - started
            )

            self.samples.append(sample)

            remaining = max(
                0,
                self.interval_seconds
                - sample["sampling_duration_seconds"]
            )

            self._stop_event.wait(remaining)


    def start(self):

        if self._thread is not None:
            raise RuntimeError(
                "Monitor instances cannot be restarted."
            )

        self.started_at = time.monotonic()

        self._thread = threading.Thread(
            target=self._sample_loop,
            daemon=True
        )

        self._thread.start()

        return self


    def stop(self):

        self._stop_event.set()

        if self._thread is not None:

            self._thread.join(timeout=15)

            if self._thread.is_alive():
                raise RuntimeError(
                    "Monitor thread did not terminate."
                )

        self.stopped_at = time.monotonic()

        return self.summary()


    def is_running(self):

        return (
            self._thread is not None
            and self._thread.is_alive()
        )


    def __enter__(self):

        return self.start()


    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback
    ):

        self.stop()

        return False


    def export_samples(self):

        # JSON round-trip returns an independent copy.

        return json.loads(
            json.dumps(self.samples)
        )


    def summary(self):

        samples = self.export_samples()

        if not samples:

            return {
                "sample_count": 0,
                "status": "NO_SAMPLES"
            }

        physical = [
            sample["physical"]
            for sample in samples
        ]

        yarn = [
            sample["yarn"]
            for sample in samples
            if sample["yarn"] is not None
        ]

        executor_containers = set()
        observed_containers = set()

        container_rss_totals = []

        daemon_rss_totals = []

        for sample in samples:

            containers = sample.get(
                "container_observations", {}
            ).get("containers", {})

            observed_containers.update(
                containers.keys()
            )

            executor_containers.update(
                container_id
                for container_id, info in containers.items()
                if info["executor_jvm_observed"]
            )

            container_rss_totals.append(
                sum(
                    item["rss_bytes_sum"]
                    for item in containers.values()
                )
            )

            daemon_rss_totals.append(
                sum(
                    item.get("rss_bytes", 0)
                    for item in sample["daemons"].values()
                )
            )

        return {
            "status": "COMPLETED",
            "sample_count": len(samples),
            "sampling_errors": list(self.errors),

            "cpu_mean_percent": statistics.mean(
                item["cpu_percent"]
                for item in physical
            ),

            "cpu_peak_sampled_percent": max(
                item["cpu_percent"]
                for item in physical
            ),

            "physical_ram_peak_sampled_bytes": max(
                item["ram_used_bytes"]
                for item in physical
            ),

            "physical_ram_min_available_bytes": min(
                item["ram_available_bytes"]
                for item in physical
            ),

            "disk_used_delta_bytes": (
                physical[-1]["disk_used_bytes"]
                - physical[0]["disk_used_bytes"]
            ),

            "yarn_allocated_memory_peak_mb": max(
                (
                    item["allocated_memory_mb"]
                    for item in yarn
                ),
                default=None
            ),

            "yarn_allocated_vcores_peak": max(
                (
                    item["allocated_vcores"]
                    for item in yarn
                ),
                default=None
            ),

            "yarn_allocated_containers_peak": max(
                (
                    item["allocated_containers"]
                    for item in yarn
                ),
                default=None
            ),

            "daemon_rss_sum_peak_sampled_bytes": max(
                daemon_rss_totals,
                default=0
            ),

            "container_rss_sum_peak_sampled_bytes": max(
                container_rss_totals,
                default=0
            ),

            "observed_container_ids": sorted(
                observed_containers
            ),

            "observed_executor_container_ids": sorted(
                executor_containers
            ),

            "measurement_scope": {
                "physical_resources": "SYSTEM_WIDE",
                "yarn_resources": "SCHEDULER_ALLOCATION",
                "container_memory": "PROCESS_RSS_SUM",
                "daemon_memory": "PROCESS_RSS_SUM",
                "hard_resource_isolation": False
            }
        }
