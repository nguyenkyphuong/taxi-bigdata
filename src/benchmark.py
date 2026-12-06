
"""Execution metrics and benchmark infrastructure V2."""

import re
import json
import math
import statistics
import urllib.request

from collections import Counter


def read_json_endpoint(url, timeout=15):

    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({})
    )

    with opener.open(url, timeout=timeout) as response:

        return json.load(response)


def nested_value(data, keys):

    current = data

    for key in keys:

        if not isinstance(current, dict):
            return None

        if key not in current:
            return None

        current = current[key]

    if (
        isinstance(current, (int, float))
        and not isinstance(current, bool)
    ):
        return current

    return None


def percentile(values, q):

    if not 0 <= q <= 100:
        raise ValueError("Invalid percentile.")

    values = sorted(values)

    if not values:
        return None

    position = (len(values) - 1) * q / 100

    lower = math.floor(position)
    upper = math.ceil(position)

    if lower == upper:
        return values[lower]

    fraction = position - lower

    return (
        values[lower] * (1 - fraction)
        + values[upper] * fraction
    )


def summarize_task_metrics(events):

    metric_paths = {
        "executor_run_time_ms":
            ("Executor Run Time",),

        "executor_cpu_time_ns":
            ("Executor CPU Time",),

        "jvm_gc_time_ms":
            ("JVM GC Time",),

        "input_bytes":
            ("Input Metrics", "Bytes Read"),

        "input_records":
            ("Input Metrics", "Records Read"),

        "output_bytes":
            ("Output Metrics", "Bytes Written"),

        "output_records":
            ("Output Metrics", "Records Written"),

        "shuffle_remote_read_bytes":
            ("Shuffle Read Metrics", "Remote Bytes Read"),

        "shuffle_local_read_bytes":
            ("Shuffle Read Metrics", "Local Bytes Read"),

        "shuffle_read_records":
            ("Shuffle Read Metrics", "Total Records Read"),

        "shuffle_write_bytes":
            ("Shuffle Write Metrics", "Shuffle Bytes Written"),

        "shuffle_write_records":
            ("Shuffle Write Metrics", "Shuffle Records Written"),

        "memory_bytes_spilled":
            ("Memory Bytes Spilled",),

        "disk_bytes_spilled":
            ("Disk Bytes Spilled",),

        "peak_execution_memory_bytes":
            ("Peak Execution Memory",)
    }

    result = {}

    for metric_name, path in metric_paths.items():

        values = []

        for event in events:

            value = nested_value(
                event.get("Task Metrics", {}),
                path
            )

            if value is not None:
                values.append(value)

        result[metric_name] = {
            "value": (
                max(values)
                if metric_name == "peak_execution_memory_bytes"
                and values
                else sum(values)
                if values
                else None
            ),
            "observed_task_attempts": len(values),
            "total_task_attempts": len(events),
            "aggregation": (
                "MAX"
                if metric_name == "peak_execution_memory_bytes"
                else "SUM"
            )
        }

    return result


def collect_spark_execution_metrics(
    events,
    expected_application_id=None
):

    if not events:
        raise ValueError("Empty Spark event log.")

    application_starts = [
        event for event in events
        if event.get("Event") ==
        "SparkListenerApplicationStart"
    ]

    application_ends = [
        event for event in events
        if event.get("Event") ==
        "SparkListenerApplicationEnd"
    ]

    if len(application_starts) != 1:
        raise ValueError(
            "Expected exactly one application start."
        )

    if len(application_ends) != 1:
        raise ValueError(
            "Expected exactly one application end."
        )

    app_start = application_starts[0]
    app_end = application_ends[0]

    application_id = app_start.get("App ID")

    if (
        expected_application_id is not None
        and application_id != expected_application_id
    ):
        raise ValueError("Spark application ID mismatch.")

    application_duration_ms = (
        int(app_end["Timestamp"])
        - int(app_start["Timestamp"])
    )

    if application_duration_ms < 0:
        raise ValueError("Invalid application duration.")

    # ----------------------------------------------
    # Task attempts: deduplicate by stage, stage
    # attempt and task attempt ID.
    # ----------------------------------------------

    unique_tasks = {}

    for event in events:

        if event.get("Event") != "SparkListenerTaskEnd":
            continue

        info = event["Task Info"]

        key = (
            event["Stage ID"],
            event["Stage Attempt ID"],
            info["Task ID"]
        )

        if key in unique_tasks:

            if unique_tasks[key] != event:
                raise ValueError(
                    f"Conflicting task events: {key}"
                )

        else:

            unique_tasks[key] = event

    task_events = list(unique_tasks.values())

    if not task_events:
        raise ValueError("No task completion events.")

    successful = [
        event for event in task_events
        if event.get(
            "Task End Reason", {}
        ).get("Reason") == "Success"
    ]

    unsuccessful = [
        event for event in task_events
        if event.get(
            "Task End Reason", {}
        ).get("Reason") != "Success"
    ]

    success_durations_ms = []

    for event in successful:

        info = event["Task Info"]

        duration = (
            info["Finish Time"] - info["Launch Time"]
        )

        if duration < 0:
            raise ValueError("Invalid task duration.")

        success_durations_ms.append(duration)

    retried_successes = [
        event for event in successful
        if event["Task Info"]["Attempt"] > 0
    ]

    retried_partitions = {
        (
            event["Stage ID"],
            event["Stage Attempt ID"],
            event["Task Info"]["Index"]
        )
        for event in retried_successes
    }

    # ----------------------------------------------
    # Executors: distinguish event count from
    # actual unique executor identities.
    # ----------------------------------------------

    added = [
        event for event in events
        if event.get("Event") ==
        "SparkListenerExecutorAdded"
    ]

    removed = [
        event for event in events
        if event.get("Event") ==
        "SparkListenerExecutorRemoved"
    ]

    executor_ids = sorted({
        str(event["Executor ID"])
        for event in added
    })

    removed_ids = sorted({
        str(event["Executor ID"])
        for event in removed
    })

    executor_loss_ids = sorted({
        str(event["Task Info"]["Executor ID"])
        for event in unsuccessful
        if event.get(
            "Task End Reason", {}
        ).get("Reason") == "ExecutorLostFailure"
    })

    stage_events = [
        event for event in events
        if event.get("Event") ==
        "SparkListenerStageCompleted"
    ]

    stage_attempts = {
        (
            event["Stage Info"]["Stage ID"],
            event["Stage Info"]["Stage Attempt ID"]
        )
        for event in stage_events
    }

    failures_by_reason = dict(Counter(
        event.get(
            "Task End Reason", {}
        ).get("Reason", "UNKNOWN")
        for event in unsuccessful
    ))

    return {
        "engine": "SPARK",
        "source": "SPARK_EVENT_LOG",
        "application_id": application_id,

        "application_duration_ms":
            application_duration_ms,

        "total_task_attempts": len(task_events),

        "successful_task_attempts": len(successful),

        "unsuccessful_task_attempts":
            len(unsuccessful),

        "successful_retry_attempts":
            len(retried_successes),

        "retried_stage_partition_count":
            len(retried_partitions),

        "retried_stage_partitions": [
            {
                "stage_id": item[0],
                "stage_attempt_id": item[1],
                "partition_index": item[2]
            }
            for item in sorted(retried_partitions)
        ],

        "failure_reasons": failures_by_reason,

        "completed_stage_attempts":
            len(stage_attempts),

        "executor_ids": executor_ids,

        "executor_count_observed":
            len(executor_ids),

        "executor_removal_event_count":
            len(removed),

        "removed_executor_ids": removed_ids,

        "unique_removed_executor_count":
            len(removed_ids),

        "executor_loss_ids_with_failed_tasks":
            executor_loss_ids,

        "successful_task_duration_ms": {
            "count": len(success_durations_ms),

            "mean": (
                statistics.mean(success_durations_ms)
                if success_durations_ms
                else None
            ),

            "p50": percentile(
                success_durations_ms, 50
            ),

            "p95": percentile(
                success_durations_ms, 95
            ),

            "p99": percentile(
                success_durations_ms, 99
            )
        },

        "successful_attempt_metrics":
            summarize_task_metrics(successful),

        "all_completed_attempt_metrics":
            summarize_task_metrics(task_events),

        "unsuccessful_attempt_metrics":
            summarize_task_metrics(unsuccessful)
    }


def collect_mapreduce_execution_metrics(
    history_server_url,
    job_id
):

    if not re.fullmatch(
        r"job_\d+_\d+", job_id
    ):
        raise ValueError("Invalid MapReduce job ID.")

    base = (
        history_server_url.rstrip("/")
        + "/ws/v1/history/mapreduce/jobs/"
        + job_id
    )

    job = read_json_endpoint(base)["job"]

    if job["id"] != job_id:
        raise ValueError("MapReduce job ID mismatch.")

    if job["state"] != "SUCCEEDED":
        raise ValueError(
            f"Job did not succeed: {job['state']}"
        )

    raw_counters = read_json_endpoint(
        base + "/counters"
    )["jobCounters"]

    if raw_counters["id"] != job_id:
        raise ValueError("Counter job ID mismatch.")

    counters = {}

    for group in raw_counters.get(
        "counterGroup", []
    ):

        group_name = group["counterGroupName"]

        for counter in group.get("counter", []):

            key = group_name + "/" + counter["name"]

            if key in counters:
                raise ValueError("Duplicate counter.")

            counters[key] = {
                "name": counter["name"],

                "group": group_name,

                "total": int(counter["totalCounterValue"]),

                "map": (
                    int(counter["mapCounterValue"])
                    if "mapCounterValue" in counter
                    else None
                ),

                "reduce": (
                    int(counter["reduceCounterValue"])
                    if "reduceCounterValue" in counter
                    else None
                )
            }

    def find_counter(group_suffix, name):

        matches = [
            item["total"]
            for item in counters.values()
            if item["group"].endswith(group_suffix)
            and item["name"] == name
        ]

        if len(matches) > 1:
            raise ValueError(
                f"Ambiguous counter: {name}"
            )

        return matches[0] if matches else None

    task_counter_names = [
        "MAP_INPUT_RECORDS",
        "MAP_OUTPUT_RECORDS",
        "COMBINE_INPUT_RECORDS",
        "COMBINE_OUTPUT_RECORDS",
        "REDUCE_INPUT_RECORDS",
        "REDUCE_OUTPUT_RECORDS",
        "REDUCE_SHUFFLE_BYTES",
        "SPILLED_RECORDS",
        "FAILED_SHUFFLE",
        "CPU_MILLISECONDS",
        "GC_TIME_MILLIS",
        "PHYSICAL_MEMORY_BYTES",
        "VIRTUAL_MEMORY_BYTES"
    ]

    selected_counters = {
        name: find_counter(
            "TaskCounter", name
        )
        for name in task_counter_names
    }

    filesystem_counters = {

        name: find_counter(
            "FileSystemCounter", name
        )

        for name in [
            "HDFS_BYTES_READ",
            "HDFS_BYTES_WRITTEN",
            "FILE_BYTES_READ",
            "FILE_BYTES_WRITTEN"
        ]
    }

    task_response = read_json_endpoint(
        base + "/tasks"
    )

    tasks = task_response["tasks"]["task"]

    task_ids = {
        task["id"] for task in tasks
    }

    if len(task_ids) != len(tasks):
        raise ValueError("Duplicate MapReduce task IDs.")

    task_types = {}

    for task_type in ["MAP", "REDUCE"]:

        matching_tasks = [
            task for task in tasks
            if task["type"] == task_type
        ]

        successful_tasks = [
            task for task in matching_tasks
            if task["state"] == "SUCCEEDED"
        ]

        durations = [
            int(task["elapsedTime"])
            for task in successful_tasks
        ]

        task_types[task_type] = {

            "total": len(matching_tasks),

            "succeeded": len(successful_tasks),

            "duration_ms": {
                "count": len(durations),
                "p50": percentile(durations, 50),
                "p95": percentile(durations, 95),
                "p99": percentile(durations, 99)
            }
        }

    return {

        "engine": "MAPREDUCE",

        "source": "JOB_HISTORY_SERVER_REST",

        "job_id": job_id,

        "state": job["state"],

        "job_duration_ms": (
            int(job["finishTime"])
            - int(job["startTime"])
        ),

        "map_tasks": int(job["mapsTotal"]),

        "reduce_tasks": int(job["reducesTotal"]),

        "maps_completed": int(job["mapsCompleted"]),

        "reduces_completed":
            int(job["reducesCompleted"]),

        "task_counts": task_types,

        "task_counters": selected_counters,

        "filesystem_counters":
            filesystem_counters,

        "all_counters": counters
    }


# ==================================================
# BENCHMARK FRAMEWORK V2
# ==================================================

import time
import hashlib
import statistics

from pathlib import Path


def canonical_fingerprint(value):

    return hashlib.sha256(
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False
        ).encode("utf-8")
    ).hexdigest()


def run_trial(
    engine,
    workload_name,
    workload,
    validator,
    monitor,
    input_records,
    input_bytes,
    runtime_config,
    dataset_fingerprint,
    trial_id,
    cache_state="UNCONTROLLED"
):

    if engine not in {"SPARK", "MAPREDUCE"}:
        raise ValueError("Unsupported benchmark engine.")

    if input_records <= 0:
        raise ValueError("Input records must be positive.")

    if input_bytes <= 0:
        raise ValueError("Input bytes must be positive.")

    if cache_state not in {
        "UNCONTROLLED",
        "WARM",
        "COLD"
    }:
        raise ValueError("Invalid cache state.")

    with monitor:

        started = time.perf_counter()

        workload_result = workload(monitor)

        elapsed = time.perf_counter() - started

    if elapsed <= 0:
        raise ValueError("Invalid workload duration.")

    # Validation is deliberately outside
    # the measured workload interval.

    validation_started = time.perf_counter()

    validation_result = validator(
        workload_result
    )

    validation_elapsed = (
        time.perf_counter() - validation_started
    )

    if validation_result["status"] != "PASS":
        raise RuntimeError("Output validation failed.")

    resource_summary = monitor.summary()

    if resource_summary["sampling_errors"]:
        raise RuntimeError("Resource monitoring failed.")

    if resource_summary["sample_count"] < 2:
        raise RuntimeError("Insufficient resource samples.")

    return {

        "status": "PASS",

        "trial_id": trial_id,

        "engine": engine,

        "workload_name": workload_name,

        "dataset_fingerprint":
            dataset_fingerprint,

        "runtime_config": runtime_config,

        "runtime_config_fingerprint":
            canonical_fingerprint(runtime_config),

        "cache_state": cache_state,

        "input_records": input_records,

        "input_bytes": input_bytes,

        "wall_clock_seconds": elapsed,

        "validation_seconds":
            validation_elapsed,

        "records_per_second":
            input_records / elapsed,

        "input_mib_per_second":
            input_bytes / (1024**2) / elapsed,

        "resource_summary": resource_summary,

        "resource_samples":
            monitor.export_samples(),

        "workload_result": workload_result,

        "validation_result": validation_result
    }


def summarize_trials(trials):

    if not trials:
        raise ValueError("Empty benchmark trial list.")

    if any(
        trial["status"] != "PASS"
        for trial in trials
    ):
        raise ValueError("Unsuccessful trial present.")

    workload_keys = {
        (
            item["workload_name"],
            item["dataset_fingerprint"],
            item["input_records"],
            item["input_bytes"],
            item["cache_state"]
        )
        for item in trials
    }

    if len(workload_keys) != 1:
        raise ValueError(
            "Incompatible benchmark workloads."
        )

    trial_ids = {
        item["trial_id"]
        for item in trials
    }

    if len(trial_ids) != len(trials):
        raise ValueError("Duplicate trial IDs.")

    output_fingerprints = {
        item["validation_result"]["output_fingerprint"]
        for item in trials
    }

    if len(output_fingerprints) != 1:
        raise ValueError(
            "Benchmark outputs are not equivalent."
        )

    summary = {}

    for engine in sorted({
        item["engine"]
        for item in trials
    }):

        selected = [
            item for item in trials
            if item["engine"] == engine
        ]

        if len({
            item["runtime_config_fingerprint"]
            for item in selected
        }) != 1:
            raise ValueError(
                "Runtime configuration changed "
                "between trials of the same engine."
            )

        durations = [
            item["wall_clock_seconds"]
            for item in selected
        ]

        throughput = [
            item["records_per_second"]
            for item in selected
        ]

        summary[engine] = {

            "trial_count": len(selected),

            "wall_clock_seconds": {
                "values": durations,
                "mean": statistics.mean(durations),
                "median": statistics.median(durations),
                "min": min(durations),
                "max": max(durations),
                "sample_stdev": (
                    statistics.stdev(durations)
                    if len(durations) >= 2
                    else None
                )
            },

            "records_per_second": {
                "mean": statistics.mean(throughput),
                "median": statistics.median(throughput)
            },

            "physical_ram_peak_sampled_bytes": max(
                item["resource_summary"][
                    "physical_ram_peak_sampled_bytes"
                ]
                for item in selected
            ),

            "yarn_allocated_memory_peak_mb": max(
                item["resource_summary"][
                    "yarn_allocated_memory_peak_mb"
                ]
                for item in selected
            ),

            "runtime_config_fingerprint":
                selected[0]["runtime_config_fingerprint"]
        }

    return summary


def save_report(path, report):

    path = Path(path)

    with path.open("x", encoding="utf-8") as stream:

        json.dump(
            report,
            stream,
            indent=2,
            sort_keys=True,
            allow_nan=False
        )

    return str(path)

