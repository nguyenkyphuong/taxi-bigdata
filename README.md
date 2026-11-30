# NYC Taxi Big Data Analytics

## 1. Project Overview

Replication and improvement of the paper:
**Big Data Trip Classification on the New York City Taxi and Uber Sensor Network (Sun et al., 2018).**

The project applies Big Data technologies to process, analyse and classify NYC taxi and Uber trips.

## 2. Dataset

Period: April – September 2014.

| Service | Files | Records |
|---|---:|---:|
| Yellow Taxi | 97 | 82,375,087 |
| Green Taxi | 26 | 8,049,224 |
| Uber | 6 | 4,534,327 |
| Total | 129 | 94,958,638 |

Total raw data size: 13.55 GB.

Raw datasets are stored externally on Google Drive.

## 3. Technologies

- Python
- Hadoop 3.4.1
- HDFS
- YARN
- Hadoop MapReduce
- Apache Spark (planned)
- Apache Hive (planned)
- Google Colab

## 4. Project Structure

```text
taxi-bigdata/
├── configs/
│   └── hadoop/
├── data/
│   └── raw/                 # External storage
├── docs/
│   └── schema_mapping.md
├── notebooks/
│   └── 04_05_hadoop_profiling.ipynb
├── reports/
│   ├── data_profile.csv
│   └── hadoop_environment.json
├── data_manifest.csv
├── .gitignore
└── README.md
```

## 5. Project Progress

- [x] Task 1 – Yellow Taxi data
- [x] Task 2 – Green Taxi data
- [x] Task 3 – Uber data collection
- [x] Task 4 – Data profiling and schema mapping
- [ ] Task 5 – Big Data environment
- [ ] Task 6 – Data preprocessing
- [ ] Task 7 – Baseline dataset preparation

## 6. Data Profiling Results

| Metric | Result |
|---|---:|
| Total records | 94,958,638 |
| Malformed records | 0 |
| GPS flagged records | 2,026,358 |
| Potential duplicate excess records | 82,998 |
| Baseline candidates | 92,932,280 |
| Validation checks | 24/24 PASS |

No raw records were removed during profiling.

## 7. Reproduction

1. Mount Google Drive in Google Colab.
2. Restore Hadoop configuration.
3. Initialise HDFS and YARN.
4. Upload raw datasets to HDFS.
5. Execute the profiling notebook.

## 8. Planned Improvements

- Random Forest classification.
- Spatial and temporal feature engineering.
- MapReduce and Spark performance comparison.
- Historical trip streaming simulation.

## 9. Limitations

- Single-node pseudo-distributed environment.
- NYC bounding box is an approximate spatial filter.
- Duplicate candidates are not confirmed duplicate trips.
- Raw datasets are excluded from Git.
