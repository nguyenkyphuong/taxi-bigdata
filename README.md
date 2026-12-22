# Big Data Analysis and Classification of Taxi/Uber Pickup Services in New York on Hadoop–Spark

Course project for **Big Data Technology (IE212.R12)**, University of Information Technology – VNU-HCM. Student: **Nguyễn Kỳ Phương** (Student ID 23521243). Supervisor: **Dr. Hà Minh Tân**. December 2026.

*Tiếng Việt: xem [README.vi.md](README.vi.md).*

This folder is the project submission, organised like a repository: the report and slides are at the root, and the source code, configuration, demo and original results are in subfolders.

## What to read first

| File | Content |
| :---- | :---- |
| `Bao_cao_IE212.R12_NguyenKyPhuong.pdf` | Project report in Vietnamese (the official submission) |
| `Report_IE212.R12_NguyenKyPhuong_EN.pdf` | English translation of the report (sources in `report_en/`) |
| `Slide_IE212.R12_NguyenKyPhuong.pptx` | Defence slides (Vietnamese), with speaker notes |
| `Video_demo.mp4` | Demo video: map lookup and streaming update with September data |

## Summary

The project builds a Hadoop/Spark/Hive system that processes all 92,982,150 yellow taxi, green taxi and Uber trips in New York from April to September 2014, with the task of identifying the dominant service in each grid cell of about 100 m. The method of the original paper (Sun et al., Journal of Internet Technology, 2018) is replicated as Baseline V2 with a Mean Region Accuracy of 59.64%; the paper's figure of 85% could not be reproduced, and the reasons are given in the report. The proposed method is Hierarchical Spatial Back-off (HSB), which estimates the service distribution on a quadtree from 100 m to 6.4 km with Dirichlet smoothing, and whose training step is just a count job on Spark.

|  | Paper's method (Baseline V2) | HSB |
| :---- | ----: | ----: |
| Mean Region Accuracy, official test, 6 months | 59.64% | **68.41%** (+8.77, 95% CI [7.86; 9.90]) |
| Learn on August → predict September | 46.40% | **64.60%** (+18.20) |
| Uber recall | **9.66%** | 6.83% |
| Training, 6 months (same YARN cluster) | 1,718 s | **24.6 s** |
| Cold query | 6,257 ms | **2.3 ms** |

## Main contributions

1. **Locating the paper's bottleneck:** 13.35% of the test cells have no data to learn from, so the "one model per cell" approach cannot answer for them.
2. **Proposing HSB:** a cell lacking data borrows information from the larger cells around it, so every cell gets an answer. Mean per-cell accuracy rises by 8.77 points.
3. **Turning the model into a count table on Spark:** training, streaming updates and lookup share one table. Training time drops from 1,718 s to 24.6 s.

Details are in Section 1.5 of the report. The reasons for the architecture are in Section 3.4.

## Folder structure

| Folder / file | Content |
| :---- | :---- |
| `src/` | Source code. Cluster setup (`bootstrap.py`, `_bootstrap_*.py`, HDFS/Hive adapters); data processing (`data/`, `features/`); Baseline (`models/`, `models/baseline_v2/`, `evaluation/`); the HSB method (`hsb/`) |
| `notebooks/` | Notebook that sets up the Hadoop/Spark/Hive cluster on Colab (`00_bootstrap_environment.ipynb`) and the preprocessing, splitting and baseline training steps |
| `configs/` | Baseline V2 configuration, the protocol lock file `hsb_protocol_lock.json`, Spark configuration |
| `demo/` | Map demo, lookup API and live streaming update (`python demo/server.py`, see `demo/README.md`) |
| `docs/` | The HSB evaluation protocol locked before scoring, the baseline replication protocol |
| `reports/` | Original results: `reports/hsb/` (HSB results, benchmarks, manifest `SHA256SUMS.txt`), `reports/task12/task12_v2_ca26ef0b9d0b/` (Baseline V2), the replication verdict and the improvement research |
| `báo cáo/` | Report sources (Quarto, Vietnamese) and the scripts that generate figures and slides; `báo cáo/render.sh` re-renders the report |
| `report_en/` | English report sources (Quarto); figures are shared with `báo cáo/figures` |
| `REPRODUCE.md` | Instructions for reproducing the results |
| `data_manifest.csv` | List of the raw data files used, with hashes |
| `Ke_hoach_Taxi_BigData_revised_V2.0.1.xlsm` | Project plan and status of each task |
| `requirements.txt` | Required Python libraries |

## Try it

The demo needs no Hadoop, only Python with `pandas` and `pyarrow`:

```sh
pip install pandas pyarrow
python demo/server.py        # open http://127.0.0.1:8765
```

To see the streaming update, click the sample point "Ô mới phát sinh tháng 9" (new cell appearing in September), then click "Chạy luồng" (run stream). Over about 35 seconds, 24 September micro-batches are added to the count cube and the cell's prediction changes live in the interface without retraining. The demo replays prepared batches; the measurement with real Spark Structured Streaming is in `reports/hsb/d_benchmarks.json`.

The full system runs on one Google Colab High-RAM VM: the notebook `notebooks/00_bootstrap_environment.ipynb` sets up a pseudo-distributed Hadoop 3.4.1 cluster (1 NameNode, 3 DataNodes, 1 ResourceManager, 3 NodeManagers), Spark 4.0.4 on YARN and a Hive metastore; the scripts in `src/hsb/` are then submitted to the cluster in the order given in `REPRODUCE.md`.

The raw data (about 13.55 GB of CSV) and the intermediate models and predictions (about 45 GB) are not in this folder because of their size. The original data come from the NYC Taxi & Limousine Commission (yellow and green taxis) and the April–September 2014 Uber data set published by FiveThirtyEight; the list of files and their hashes is in `data_manifest.csv`.

## Checking the integrity of the results

Every number in the report comes from result files with SHA-256 hashes. You can check that the files in this folder match the manifest with:

```sh
sha256sum -c reports/hsb/SHA256SUMS.txt
```

A full check (recomputing Mean Region Accuracy from the count cube and the stored predictions) also needs the project's `models/` and `data/` folders; how to run it is described in `REPRODUCE.md`.
