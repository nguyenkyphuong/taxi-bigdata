# Spark–MapReduce Output Equivalence

## Research scope

- Run ID: task9a_cb811c1e19f7
- Snapshot: baseline_2014_v1
- Accepted input records: 92,982,150
- Grid: 0.001 degree, HALF_UP rounding.
- Aggregation key: pickup_month, region_id, service_type.
- Measure: pickup count.

## Implementation

Spark and Hadoop MapReduce independently read the same
accepted Parquet snapshot from HDFS.

Spark uses the validated DataFrame grid assignment.
MapReduce uses Java BigDecimal, ParquetInputFormat,
Mapper, Combiner and Reducer.

Both execute on YARN, sequentially.

## Reconciliation

Method: distributed full outer join.

| Metric | Result |
|---|---:|
| Spark input records | 92,982,150 |
| MapReduce input records | 92,982,150 |
| Union keys | 508,403 |
| Matched keys | 508,403 |
| Missing in MapReduce | 0 |
| Extra in MapReduce | 0 |
| Count mismatches | 0 |
| Absolute count difference | 0 |
| Key equivalence | 100.00% |

**Acceptance: PASS.**

## Interpretation

The two engines produced equivalent regional pickup
aggregations across the complete accepted snapshot.

This demonstrates output consistency for the tested
data and aggregation specification.

It does not establish universal correctness for every
possible dataset or workload.

## Performance limitation

- Spark regional aggregation: 542.88 seconds.
- MapReduce execution: 449.78 seconds.

These durations use different measurement boundaries
and output formats. They are not formal comparative
benchmark results.

## Evidence

- cell5b_acceptance.json
- cell6_acceptance.json
- cell7_acceptance.json
- cell8_acceptance.json
