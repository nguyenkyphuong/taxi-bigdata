# Research Infrastructure — V2.0

## Modules
| Module | Responsibility |
|---|---|
| bootstrap.py | Lifecycle and application submission |
| config_loader.py | Policy and effective runtime configuration |
| artifact_manager.py | Persistent artifact manifests and provenance |
| hdfs_artifact_adapter.py | Verified HDFS export/persistence/restore |
| hive_artifact_adapter.py | Portable Hive metadata |
| resource_monitor.py | Sampled resource measurements |
| benchmark.py | Trials and execution metrics |

Seven private phase modules implement installation, network, Hadoop, raw recovery, Spark, Hive and supervision. Do not run them independently.

## Submit a Spark application
After B0–B7, use:

```python
application, monitor_summary = BOOTSTRAP.submit(
    script_path, args=[], hive=True,
    name="unique_research_application", timeout=600
)
```

Use a real script, unique name and workload-appropriate timeout. Sequential Hive applications only. Supervisor verifies YARN identity and final status. Policy: `configs/spark/resource_policy.json`; templates: `configs/bootstrap_templates.json`; effective settings: `BOOTSTRAP.resolved`; HDFS URI: `BOOTSTRAP.ns["HDFS_URI_V2"]`. Record configuration fingerprints; do not use old local-mode settings.

## Artifact lifecycle
HDFS output → verified local staging → persistent Google Drive payload; recovery reverses this. Each artifact includes `payload/` and `_artifact_manifest.json` with file sizes, SHA256 and provenance (task ID, source, configuration fingerprint, dataset fingerprint, recovery metadata). Unique IDs; no overwrite of conflicting outputs.

| Category | Drive location |
|---|---|
| processed | data/processed |
| snapshot | data/snapshots |
| features | data/features |
| model | models |
| report | reports/artifacts |
| benchmark | benchmarks |
| smoke | smoke_tests/artifacts |

B6 accepts explicit processed/snapshot/features/model recovery requests. Example only, requires existing verified artifact:

```python
BOOTSTRAP.b6([{
    "category": "processed",
    "artifact_id": "example_processed_v1",
    "hdfs_destination": "/taxi-bigdata/processed/example_processed_v1"
}])
```

B6 does not recreate Hive metadata automatically. Use `capture_table_metadata()` and `restore_external_table()` with current HDFS URI. Adapter supports external nonpartitioned Parquet tables with supported primitive/decimal columns; nested and partitioned schemas need additional validation. Never overwrite conflicting tables.

## Monitoring and benchmarking
ResourceMonitor samples system-wide CPU/RAM/disk, YARN scheduler allocation, daemon/container RSS and container IDs. Sampled peaks may miss true peaks; summed RSS may double-count shared memory. Execution metrics come from Spark event logs and MapReduce JobHistoryServer REST API. Executor failure/retry was tested, not host failure tolerance.

For official benchmarks record dataset/configuration fingerprints, equivalent workload semantics, output correctness, records/bytes, wall time, throughput, resource samples, cache conditions, repeated trials and execution metrics. Historical synthetic trials validate the framework only; unequal resources and uncontrolled cache prevent general engine speed conclusions.

## Research safety and acceptance
Raw dataset immutable; filter only in separately identified outputs under the locked research protocol. Never collect full raw data or convert it to Pandas. Preserve leakage controls and distinguish baseline from improvement.

Evidence: `cache/migration_checkpoints/`, `cache/distributed_acceptance/`, `cache/bootstrap_v2_acceptance/`. These are historical evidence, not rebuild dependencies.

Integrated recovery verified 26 files, 288201 bytes, 22 blocks/44 replicas, 12000 synthetic rows and 2400 identical regenerated classifications, portable Hive metadata and model reload without retraining. Complete VM-loss recovery and nonempty B6 research recovery have not been demonstrated. All synthetic metrics are infrastructure results, not research results.

Next: Task 8 — Research Protocol before official profiling and preprocessing.


## Final release acceptance

- Architecture version: 2.0.
- Official Bootstrap release: 2.0.1.
- Fresh-runtime deployment: PASS.
- Research shuffle partitions: 101.
- Full raw recovery: 129/129 files verified.
- Candidate ZIP runtime dependency: NONE.
- Research experiments: NOT STARTED.

Notebook integrity is verified using ordered cell
types and source contents, excluding execution
outputs, counts and mutable metadata.

All other protected files retain byte-level SHA256
verification.

The three logical workers share one physical VM.

The current release status is recorded in
reports/environment_release.json and
reports/migration_acceptance.json.

Recovery of non-empty research artifacts after
complete VM loss has not yet been validated.

Next research task: Task 8 — Research Protocol.
