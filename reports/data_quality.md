# Taxi Big Data — Data Quality Report

## Dataset

- Snapshot: `baseline_2014_v1`
- Period: April–September 2014
- Timezone: America/New_York
- Source: Task 6 committed Parquet artifact

## Record reconciliation

| Service | Raw | Accepted | Rejected |
|---|---:|---:|---:|
| green | 8,049,224 | 8,034,716 | 14,508 |
| uber | 4,534,327 | 4,534,327 | 0 |
| yellow | 82,375,087 | 80,413,107 | 1,961,980 |
| Total | 94,958,638 | 92,982,150 | 1,976,488 |

- Acceptance rate: 97.9186%
- Rejection rate: 2.0814%

## Month-service reconciliation

| Month | Service | Accepted records |
|---|---|---:|
| 2014-04 | green | 1,306,835 |
| 2014-04 | uber | 564,516 |
| 2014-04 | yellow | 14,321,682 |
| 2014-05 | green | 1,418,664 |
| 2014-05 | uber | 652,435 |
| 2014-05 | yellow | 14,421,650 |
| 2014-06 | green | 1,335,020 |
| 2014-06 | uber | 663,844 |
| 2014-06 | yellow | 13,449,467 |
| 2014-07 | green | 1,271,288 |
| 2014-07 | uber | 796,121 |
| 2014-07 | yellow | 12,755,933 |
| 2014-08 | green | 1,342,883 |
| 2014-08 | uber | 829,275 |
| 2014-08 | yellow | 12,352,684 |
| 2014-09 | green | 1,360,026 |
| 2014-09 | uber | 1,028,136 |
| 2014-09 | yellow | 13,111,691 |

## Integrity and reproducibility

- Task 6 source artifact: COMMITTED
- HDFS payload SHA256: 132/132 PASS
- External tables: 2/2 PASS
- Parquet files: 130/130 PASS
- Accepted partitions: 18/18 PASS
- Service-level reconciliation: PASS
- Full dataset dual content fingerprints: PASS
- HDFS replication: 191 blocks, 382 replicas
- Partitioned metadata recovery smoke test: PASS
- No additional dataset filtering or preprocessing
- No duplicate removal or class balancing
- No additional physical dataset copy

## Recovery procedure

1. Initialize a fresh runtime using official Bootstrap.
2. Restore processed artifact task6 through B6.
3. Complete B7 health validation.
4. Verify the snapshot and source manifests.
5. Verify the restored HDFS payload against source SHA256.
6. Resolve the current runtime HDFS URI.
7. Replace `${HDFS_URI}` in the saved DDL template.
8. Execute the DDL through Spark SQL with Hive on YARN when both production tables are absent.
9. Validate schema, locations, partitions and row counts. If tables already exist, validate rather than overwrite them.

## Limitations

- Logical snapshot, not an HDFS native snapshot.
- Source immutability is enforced by workflow and verification.
- Dual fingerprint is not exact EXCEPT ALL equality.
- Metadata recovery tested using a synthetic partitioned table.
- Full production metadata recovery after another runtime loss has not yet been tested.
- Three logical workers share one physical host.

## Source fingerprint

`abd8a29005a2fa4adf9f6a77650ec7e5bac1977a063fd5176b87359a83986b02`
