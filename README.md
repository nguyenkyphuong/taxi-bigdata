# Taxi Big Data — Replication and Improvement

Research based on *Big Data Trip Classification on the New York City Taxi and Uber Sensor Network*, DOI: 10.3966/160792642018031902027.

## Status
Raw collection and infrastructure acceptance completed. Official V2 release installed; legacy cleanup pending. Official research profiling, preprocessing, baseline classification, improvements and evaluation have not started. Next task: Task 8 — Research Protocol.

## Start here
Open `notebooks/00_bootstrap_environment.ipynb` in Colab, select a High-RAM CPU runtime and execute B0–B7 sequentially. Stop on failure. B0 verifies the official source against `configs/release_manifest.json`; no candidate ZIP upload is required. Same-kernel reuse is supported. Never manually format existing HDFS metadata.

## Architecture
One Colab physical VM, three logical workers, ten Hadoop daemons, HDFS replication 2, MapReduce and Spark on YARN, Hive with embedded Derby. Google Drive provides persistent storage. This is not a three-machine cluster.

## Raw dataset (April–September 2014)
| Service | Files | Bytes |
|---|---:|---:|
| Yellow | 97 | 12014491921 |
| Green | 26 | 1322450213 |
| Uber | 6 | 209715627 |
| Total | 129 | 13546657761 |

Source: `data/raw/`; manifest: `data_manifest.csv`; HDFS: `/taxi-bigdata/raw`. Historical row counts are not new profiling results. Raw data remains immutable.

## Project layout
- `src/`, `configs/`: official implementation and policy.
- `notebooks/`: bootstrap and research workflows.
- `data/`, `models/`, `benchmarks/`: research inputs and outputs.
- `docs/`, `reports/`: methodology, technical documentation and evidence.
- `cache/`: installer and acceptance evidence, not research inputs.
- `smoke_tests/`: isolated infrastructure tests, not research results.

## Research rules
Lock the protocol before profiling; replicate the paper before improvements; distinguish paper-defined methods from implementation assumptions; control leakage; use full accepted datasets for official experiments; sample only for development; record data and configuration fingerprints. Never collect the entire raw dataset to the driver or overwrite raw files. Synthetic accuracy and infrastructure timings are not research results.

Read `docs/paper_review.md`, `docs/environment_setup.md`, `docs/research_infrastructure.md`, `reports/distributed_acceptance.json` and `reports/environment_release.json`.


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
