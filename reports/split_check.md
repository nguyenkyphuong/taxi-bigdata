# Task 10 — Train/Test Split and Leakage Validation

## 1. Research scope

- Snapshot: `baseline_2014_v1`.
- Production run: `task10_71fc57cccbcd`.
- Period: April–September 2014.
- Accepted records: 92,982,150.
- Services: Yellow Taxi, Green Taxi and Uber.
- Protocol: baseline_replication_protocol.md, V1.0.
- Execution: Apache Spark on YARN, client mode.
- No sampling, resampling, filtering or deduplication was applied to the production split.

## 2. Split methodology

The split follows the approved paper-inspired replication protocol. Each month is split into approximately 80% training and 20% testing.

Exact duplicates are assigned together using `duplicate_group_id`.

The deterministic SHA256 key is:

```text
2026|split|yyyy-MM|duplicate_group_id
```

The first 15 hexadecimal digits of the digest are converted into integer h.

A record is assigned to train if 5*h < 4*16^15; otherwise it is assigned to test.

Within train, a second independent hash key is used:

```text
2026|validation|yyyy-MM|duplicate_group_id
```

The same threshold produces approximately 80% fit and 20% validation within train.

Test records have NULL train_subset. The test assignment is fixed for A1, A2 and A3.

No region-level stratification was applied. Exact ratios are not forced.

## 3. Global split distribution

| Subset | Records | Share of all records |
|---|---:|---:|
| train | 74,385,047 | 79.999276% |
| test | 18,597,103 | 20.000724% |
| fit | 59,514,545 | 64.006420% |
| validation | 14,870,502 | 15.992857% |

- Fit and validation are subsets of train, not additional records.
- Fit within train: 80.008748%.

## 4. Monthly distribution

| Month | Records | Train | Test | Fit | Validation | Train % |
|---|---:|---:|---:|---:|---:|---:|
| 2014-04 | 16,193,033 | 12,956,743 | 3,236,290 | 10,365,242 | 2,591,501 | 80.014306% |
| 2014-05 | 16,492,749 | 13,194,157 | 3,298,592 | 10,556,198 | 2,637,959 | 79.999744% |
| 2014-06 | 15,448,331 | 12,357,694 | 3,090,637 | 9,885,911 | 2,471,783 | 79.993716% |
| 2014-07 | 14,823,342 | 11,860,246 | 2,963,096 | 9,487,391 | 2,372,855 | 80.010608% |
| 2014-08 | 14,524,842 | 11,618,227 | 2,906,615 | 9,297,788 | 2,320,439 | 79.988664% |
| 2014-09 | 15,499,853 | 12,397,980 | 3,101,873 | 9,922,015 | 2,475,965 | 79.987726% |

## 5. Month-service distribution

| Month | Service | Records | Train | Test | Fit | Validation |
|---|---|---:|---:|---:|---:|---:|
| 2014-04 | yellow | 14,321,682 | 11,459,170 | 2,862,512 | 9,166,754 | 2,292,416 |
| 2014-04 | green | 1,306,835 | 1,045,764 | 261,071 | 836,725 | 209,039 |
| 2014-04 | uber | 564,516 | 451,809 | 112,707 | 361,763 | 90,046 |
| 2014-05 | yellow | 14,421,650 | 11,537,779 | 2,883,871 | 9,231,519 | 2,306,260 |
| 2014-05 | green | 1,418,664 | 1,134,226 | 284,438 | 906,992 | 227,234 |
| 2014-05 | uber | 652,435 | 522,152 | 130,283 | 417,687 | 104,465 |
| 2014-06 | yellow | 13,449,467 | 10,759,261 | 2,690,206 | 8,607,187 | 2,152,074 |
| 2014-06 | green | 1,335,020 | 1,067,394 | 267,626 | 853,914 | 213,480 |
| 2014-06 | uber | 663,844 | 531,039 | 132,805 | 424,810 | 106,229 |
| 2014-07 | yellow | 12,755,933 | 10,205,331 | 2,550,602 | 8,163,015 | 2,042,316 |
| 2014-07 | green | 1,271,288 | 1,017,995 | 253,293 | 814,636 | 203,359 |
| 2014-07 | uber | 796,121 | 636,920 | 159,201 | 509,740 | 127,180 |
| 2014-08 | yellow | 12,352,684 | 9,880,391 | 2,472,293 | 7,906,399 | 1,973,992 |
| 2014-08 | green | 1,342,883 | 1,073,920 | 268,963 | 859,705 | 214,215 |
| 2014-08 | uber | 829,275 | 663,916 | 165,359 | 531,684 | 132,232 |
| 2014-09 | yellow | 13,111,691 | 10,488,368 | 2,623,323 | 8,393,456 | 2,094,912 |
| 2014-09 | green | 1,360,026 | 1,086,886 | 273,140 | 870,190 | 216,696 |
| 2014-09 | uber | 1,028,136 | 822,726 | 205,410 | 658,369 | 164,357 |

## 6. Content integrity and leakage validation

| Check | Result |
|---|---:|
| Distinct record IDs | 92,982,150 |
| Duplicate record IDs | 0 |
| Reassignment mismatches | 0 |
| Distinct duplicate groups | 92,899,389 |
| Multi-record groups | 82,405 |
| Records in duplicate groups | 165,166 |
| Duplicate excess records | 82,761 |
| Maximum group multiplicity | 146 |
| Train/test leaking groups | 0 |
| Fit/validation leaking groups | 0 |
| Cross-month groups | 0 |
| Source identity fingerprints | 2/2 matched |
| Persisted output fingerprints | 2/2 matched |

The identity audit used full-dataset distributed aggregation. Content equivalence used two salted xxHash64 decimal sums together with counts and schema checks.

These fingerprints are probabilistic integrity checks rather than a mathematical proof of collision-free equality.

Exact-duplicate leakage was not detected. Near-duplicate leakage was not evaluated.

## 7. Spatial grid equivalence

| Metric | Result |
|---|---:|
| Unique geographic regions | 100,234 |
| Active month-region pairs | 294,811 |
| Matched Task 9 keys | 508,403 |
| Missing keys | 0 |
| Extra keys | 0 |
| Count mismatches | 0 |
| Absolute count difference | 0 |

## 8. Regional coverage

The coverage unit is a month-region pair, not a distinct geographic region.

| Coverage indicator | Result |
|---|---:|
| active regions | 294,811 |
| train regions | 272,414 |
| test regions | 167,532 |
| both regions | 145,135 |
| train only regions | 127,279 |
| test only regions | 22,397 |
| single class train regions | 138,040 |
| multi class train regions | 134,374 |
| single class fit regions | 127,213 |
| multi class fit regions | 124,653 |
| fit regions | 251,866 |
| validation regions | 154,896 |
| fit validation both regions | 134,348 |
| fit only regions | 117,518 |
| validation only regions | 20,548 |
| test regions single class train | 33,359 |
| test regions multi class train | 111,776 |
| test records | 18,597,103 |
| test records with regional train | 18,572,720 |
| test records without regional train | 24,383 |
| test records single class train | 91,155 |
| test records multi class train | 18,481,565 |
| test records unseen train class | 43,092 |
| validation records | 14,870,502 |
| validation records without regional fit | 22,358 |
| validation records unseen fit class | 39,629 |
| test region coverage pct | 86.631211% |
| test record coverage pct | 99.868888% |

### Monthly coverage

| Month | Active | Both | Train-only | Test-only | Region coverage | Record coverage |
|---|---:|---:|---:|---:|---:|---:|
| 2014-04 | 44,436 | 23,122 | 18,237 | 3,077 | 88.255277% | 99.896517% |
| 2014-05 | 48,337 | 24,368 | 20,415 | 3,554 | 87.271685% | 99.883102% |
| 2014-06 | 48,196 | 23,817 | 20,674 | 3,705 | 86.538042% | 99.870318% |
| 2014-07 | 50,302 | 23,950 | 22,331 | 4,021 | 85.624397% | 99.852047% |
| 2014-08 | 51,982 | 25,018 | 22,898 | 4,066 | 86.019805% | 99.846695% |
| 2014-09 | 51,558 | 24,860 | 22,724 | 3,974 | 86.217660% | 99.860407% |

Region coverage = both_regions / test_regions.

Record coverage = test_records_with_regional_train / test_records.

Coverage measures training-data availability. It does not establish that a regional model is trainable or successfully fitted.

## 9. Regional support distribution

| Subset | Support | Month-region pairs | Records |
|---|---|---:|---:|
| records | 1 | 103,009 | 103,009 |
| records | 2-9 | 94,253 | 368,527 |
| records | 10-49 | 45,025 | 1,021,478 |
| records | 50-99 | 12,800 | 899,626 |
| records | 100-499 | 18,161 | 4,210,403 |
| records | 500-999 | 5,087 | 3,618,185 |
| records | 1000+ | 16,476 | 82,760,922 |
| train | 0 | 22,397 | 0 |
| train | 1 | 95,040 | 95,040 |
| train | 2-9 | 87,294 | 342,481 |
| train | 10-49 | 42,108 | 955,804 |
| train | 50-99 | 11,595 | 816,725 |
| train | 100-499 | 16,555 | 3,848,850 |
| train | 500-999 | 4,899 | 3,509,891 |
| train | 1000+ | 14,923 | 64,816,256 |
| fit | 0 | 42,945 | 0 |
| fit | 1 | 87,722 | 87,722 |
| fit | 2-9 | 80,859 | 317,328 |
| fit | 10-49 | 39,372 | 888,307 |
| fit | 50-99 | 10,437 | 732,103 |
| fit | 100-499 | 15,346 | 3,578,711 |
| fit | 500-999 | 4,671 | 3,362,437 |
| fit | 1000+ | 13,459 | 50,547,937 |
| validation | 0 | 139,915 | 0 |
| validation | 1 | 54,098 | 54,098 |
| validation | 2-9 | 51,694 | 205,101 |
| validation | 10-49 | 22,935 | 500,845 |
| validation | 50-99 | 6,338 | 446,186 |
| validation | 100-499 | 11,096 | 2,732,675 |
| validation | 500-999 | 4,229 | 3,021,402 |
| validation | 1000+ | 4,506 | 7,910,195 |
| test | 0 | 127,279 | 0 |
| test | 1 | 58,234 | 58,234 |
| test | 2-9 | 55,567 | 220,343 |
| test | 10-49 | 25,257 | 547,694 |
| test | 50-99 | 6,807 | 481,256 |
| test | 100-499 | 11,419 | 2,775,937 |
| test | 500-999 | 4,480 | 3,205,779 |
| test | 1000+ | 5,768 | 11,307,860 |

## 10. Research findings and limitations

- Region coverage is substantially lower than record coverage because trips are concentrated in a subset of active regions.
- Many training regions contain only one service class. Standard multiclass logistic regression cannot be fitted independently to all such regions.
- Regions with no regional training data must be accounted for explicitly in evaluation.
- No regions were excluded to improve accuracy.
- Support buckets are descriptive statistics, not model eligibility thresholds.
- Model eligibility, hyperparameters and fallback rules must be determined using fit/validation or permitted training data only.
- Test-label diagnostics are descriptive and must not be used for tuning or model selection.
- No classification model has been trained or evaluated in Task 10.
- No accuracy improvement over the original paper is claimed.
- The bounded smoke sample was not designed to be statistically representative.

## 11. Dataset schema and downstream contract

| Column | Data type |
|---|---|
| `record_id` | string |
| `duplicate_group_id` | string |
| `pickup_month` | string |
| `pickup_latitude` | double |
| `pickup_longitude` | double |
| `label` | int |
| `region_id` | string |
| `split` | string |
| `train_subset` | string |

- Baseline A1 features: pickup_latitude and pickup_longitude only.
- Label: yellow=0, green=1, uber=2.
- Routing: pickup_month and region_id.
- Identity and split columns must not be supplied as predictive features.
- Additional features must preserve the fixed assignment through record_id and validated lineage.
- Test assignment must not be regenerated or adjusted for A1/A2/A3.

## 12. Artifact publication and recovery

- Artifact ID: `task10`.
- Category: `features`.
- Status: COMMITTED.
- Persistent path: `data/features/task10/`.
- Official HDFS path: `/taxi-bigdata/features/task10`.
- Logical bytes: 13,815,662,774.
- Logical GiB: 12.8668.
- Parquet files: 186.
- Verified files: 187.
- Logical partitions: 12.
- Logical blocks: 188.
- Actual replicas: 376.
- Persistent SHA256 verification: PASS.
- Official HDFS SHA256 verification: PASS.
- Same-runtime HDFS replication validation: PASS.
- Fresh-runtime restoration of Task 10: NOT EXECUTED. Required before downstream use in a new runtime.

Recovery request:

```python
[
    {
        "category": "features",
        "artifact_id": "task10",
        "hdfs_destination": "/taxi-bigdata/features/task10"
    }
]
```

## 13. Reproducibility fingerprints

- Source artifact: `abd8a29005a2fa4adf9f6a77650ec7e5bac1977a063fd5176b87359a83986b02`.
- Snapshot artifact: `85789ea853ef44d40b539c08d25333d4815e8910d575befea5d338248304f904`.
- Task 9 artifact: `c8685df4eed92b3e0b4f7611506a6a568fd15e7c318a77a778732291efe1da31`.
- Protocol SHA256: `879291e334d92345a6568c54d88a2667475f50d2c889e7a50432b7dca6e4469f`.
- Grid module SHA256: `da9ca2741ec79530fdd86d783c2ddc33d41fd3f9f00c2948ac3395b1d1747435`.
- Split module SHA256: `7a90504f0a7b48a9baae85ccf9263925f98b9e98832cb2c71bf463214a683d87`.
- Configuration fingerprint: `0078aa6d656fa5382b8ae220c3e111749b571071e36343acebf9a252ecd2137d`.
- Task 10 artifact fingerprint: `f6cb238aec3574cfc806a427e00bd787a42b9c17ca89d6a0934a1a28092871af`.
- Manifest SHA256: `aadf7ed1a2035dd9087b575f653078a607bed8f4bac3c27508603d1b66826d4f`.

## 14. Execution performance

| Checkpoint | Elapsed seconds |
|---|---:|
| cell1 | 28.98 |
| cell1b | 68.20 |
| cell2a | 1.84 |
| cell2b | 104.29 |
| cell3a | 19.21 |
| cell3b | 1099.65 |
| cell3c1 | 513.67 |
| cell3c2 | 113.25 |
| cell4a | 812.51 |

Recorded checkpoint elapsed sum: 2761.60 seconds.

This excludes Bootstrap, previous discarded runtime executions and user idle time. It is not an end-to-end performance benchmark.

## 15. Conclusion

The full accepted dataset has been assigned to reproducible training and testing subsets. All data-processing, exact-duplicate leakage, regional equivalence and publication checks completed successfully.

The committed assignment is the fixed data contract for downstream baseline and improvement experiments. No further splitting is permitted.
