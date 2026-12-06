# Environment Setup — Distributed Infrastructure V2.0

## Deployment and requirements
MULTI_PROCESS_LOOPBACK: one Linux x86_64 Colab VM, master at 127.0.0.1 and three logical workers at 127.0.0.2–4. Mac is for development/control. No Docker required. Minimum 8 CPU cores, 48 GiB total RAM, 36 GiB available before fresh bootstrap; Standard RAM unsupported. GPU unnecessary. Physical storage budget includes replicated payload, staging, overhead, cache allowance and 30 GiB reserve. Do not sum DataNode capacities: all share one physical disk.

## Validated software
| Component | Version |
|---|---|
| Hadoop | 3.4.1 |
| Spark / PySpark | 4.0.4 |
| Scala | 2.13.16 |
| Hive libraries | 2.3.10 |
| Derby | 10.16.1.1 |
| Java for Hadoop | 11 |
| Java for Spark | 17 |

Hadoop installer cache on Drive is reused after checksum validation. Java environments are separate.

## Hadoop, HDFS and YARN
Master services: NameNode, SecondaryNameNode, ResourceManager, JobHistoryServer. Each worker runs a DataNode and NodeManager; ten daemons total. Ports are allocated dynamically; use the active HDFS URI, never hard-code the observed RPC port 21000.

HDFS raw path `/taxi-bigdata/raw`: 129 files, 13,546,657,761 bytes, 128 MiB blocks, 163 logical blocks and 326 replicas. Replicated payload approximately 25.23 GiB. Each worker registers 8192 MiB and 2 vcores with YARN; total 24576 MiB and 6 vcores. Scheduler allocation is not physical memory consumption. No hard resource or network namespace isolation. DataNode-process recovery and automatic re-replication were tested; physical host/disk failure tolerance was not demonstrated.

## Spark and Hive
Spark master `yarn`, client mode; driver heap 3 GiB outside YARN, max result 512 MiB; two executors, 2 cores and 5 GiB heap + 1 GiB overhead each; AM 1 GiB + 512 MiB overhead, 1 core. Total configured YARN budget 13824 MiB and 5 vcores. Dynamic allocation disabled, Kryo and AQE enabled, default parallelism 4, effective research shuffle partitions 101 (smoke template 16).

Hive catalog uses embedded Derby at `/content/taxi_distributed_runtime/hive/metastore_db`; warehouse logical path `/taxi-bigdata/warehouse`. Research DB `taxi_bigdata`, smoke DB `taxi_smoke_test`. Sequential Hive access only.

## Official Bootstrap
`notebooks/00_bootstrap_environment.ipynb`:
| Phase | Purpose |
|---|---|
| B0 | Verify official release, stage local modules |
| B1 | Runtime/project preflight |
| B2 | Software install/reuse |
| B3 | Cluster initialize/reuse |
| B4 | Recover/verify all raw files |
| B5 | Spark/YARN/Hive initialization |
| B6 | Explicit research payload recovery |
| B7 | Final health/evidence |

Official source verified by `configs/release_manifest.json`. Local staging retains historical candidate directory name; not a separate official release. Private phase modules are not standalone entrypoints.

Fresh runtime refuses unowned services or existing metadata. Owned reuse preserves the same instance and kernel, daemon and storage identities, uploads only missing raw files, and checks content. Kernel reset takeover is not implemented. New VM requires fresh initialization. Never overwrite conflicting raw files or terminate unrelated processes. Stop on errors.

## Evidence and timing
Candidate fresh raw recovery: 311.63 s; same-kernel reuse test: 89.68 s including independent checks. Existing raw files are preverified before the final SHA256 timing summary, so that phase's timing excludes earlier checksum work. Not research benchmarks. Official B0 and same-kernel reuse passed; full official fresh-runtime run after legacy cleanup remains unverified.
