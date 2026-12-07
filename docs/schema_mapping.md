# Schema Mapping — Taxi Big Data

Official schema mapping for the baseline replication dataset.

Based on Research Protocol V1.0 and full-scale Task 4 profiling.


## Official Task 4 — Full-scale profiling

- Date: 2026-12-07
- Bootstrap: V2.0.1
- Protocol: V1.0 — APPROVED
- Protocol SHA256: `879291e334d92345a6568c54d88a2667475f50d2c889e7a50432b7dca6e4469f`
- Manifest SHA256: `27237e288c78d1d68175886b31f702c006c08870a6dcd92c15ff63140ec1ec1a`
- Engines: Spark on YARN and Hadoop MapReduce.
- Input: all 129 raw CSV files.
- Sampling: NONE.
- Raw records removed: 0.

### Verified schema variants

| Service | Files | Columns | Source fields |
|---|---:|---:|---|
| green | 26 | 20 | `vendorid`, `lpep_pickup_datetime`, `lpep_dropoff_datetime`, `store_and_fwd_flag`, `ratecodeid`, `pickup_longitude`, `pickup_latitude`, `dropoff_longitude`, `dropoff_latitude`, `passenger_count`, `trip_distance`, `fare_amount`, `extra`, `mta_tax`, `tip_amount`, `tolls_amount`, `ehail_fee`, `total_amount`, `payment_type`, `trip_type` |
| uber | 6 | 4 | `Date/Time`, `Lat`, `Lon`, `Base` |
| yellow | 8 | 20 | `:id`, `vendor_id`, `pickup_datetime`, `dropoff_datetime`, `passenger_count`, `trip_distance`, `pickup_longitude`, `pickup_latitude`, `store_and_fwd_flag`, `dropoff_longitude`, `dropoff_latitude`, `payment_type`, `fare_amount`, `mta_tax`, `tip_amount`, `tolls_amount`, `total_amount`, `imp_surcharge`, `extra`, `rate_code` |
| yellow | 89 | 19 | `vendor_id`, `pickup_datetime`, `dropoff_datetime`, `passenger_count`, `trip_distance`, `pickup_longitude`, `pickup_latitude`, `store_and_fwd_flag`, `dropoff_longitude`, `dropoff_latitude`, `payment_type`, `fare_amount`, `mta_tax`, `tip_amount`, `tolls_amount`, `total_amount`, `imp_surcharge`, `extra`, `rate_code` |

### Canonical pickup mapping

| Service | Timestamp | Latitude | Longitude |
|---|---|---|---|
| Yellow | pickup_datetime | pickup_latitude | pickup_longitude |
| Green | lpep_pickup_datetime | pickup_latitude | pickup_longitude |
| Uber | Date/Time | Lat | Lon |

- Timezone: America/New_York.
- Yellow optional `:id` occurs in 8 files.
- `:id` is source metadata, not a universal record ID.
- Stable logical record ID must be implemented in Task 6.
- Preserve original coordinates before grid rounding.
- All duplicate candidates remain in raw data.

### Source inventory

| Service | Source URL | Usage terms verification |
|---|---|---|
| green | https://data.cityofnewyork.us/resource/2np7-5jsg.json | VERIFIED - NYC Open Data Terms of Use |
| uber | https://github.com/fivethirtyeight/uber-tlc-foil-response | SOURCE VERIFIED - FOIL disclosure; explicit license not identified |
| yellow | https://data.cityofnewyork.us/resource/gkne-dk5s.json | VERIFIED - NYC Open Data Terms of Use |

Source URLs and hashes are retained in the protected manifest.
Source and usage metadata reviewed; see documented limitations.

### Data quality summary

| Service | Rows | Core valid | Invalid GPS | Zero GPS | Outside diagnostic bbox | Exact duplicate excess | Near duplicate excess |
|---|---:|---:|---:|---:|---:|---:|---:|
| green | 8049224 | 8034716 | 0 | 14508 | 122 | 148 | 8495 |
| uber | 4534327 | 4534327 | 0 | 0 | 191 | 82581 | 84308 |
| yellow | 82375087 | 80413107 | 42 | 1961938 | 2486 | 269 | 7123 |

Quality flags may overlap.
CORE_VALID is not final preprocessing acceptance.
Diagnostic bbox is not an NYC administrative boundary.
Duplicate candidates are not confirmed duplicate trips.

### Monthly distribution

| Service | Pickup month | Rows |
|---|---|---:|
| green | 2014-04 | 1309155 |
| green | 2014-05 | 1421503 |
| green | 2014-06 | 1337759 |
| green | 2014-07 | 1273973 |
| green | 2014-08 | 1344941 |
| green | 2014-09 | 1361893 |
| uber | 2014-04 | 564516 |
| uber | 2014-05 | 652435 |
| uber | 2014-06 | 663844 |
| uber | 2014-07 | 796121 |
| uber | 2014-08 | 829275 |
| uber | 2014-09 | 1028136 |
| yellow | 2014-04 | 14618759 |
| yellow | 2014-05 | 14774041 |
| yellow | 2014-06 | 13813029 |
| yellow | 2014-07 | 13106365 |
| yellow | 2014-08 | 12688877 |
| yellow | 2014-09 | 13374016 |

### Missing values

| Service | Field | Missing count |
|---|---|---:|
| green | ehail_fee | 8049224 |
| green | trip_type | 84118 |
| yellow | extra | 82375087 |
| yellow | store_and_fwd_flag | 42114351 |

### Execution evidence

| Metric | Spark | MapReduce |
|---|---:|---:|
| Wall seconds | 1037.85 | 1140.73 |
| Application ID | application_1796633147190_0002 | application_1796633147190_0003 |
| Rows | 94958638 | 94958638 |
| CPU mean (%) | 58.23 | 61.19 |
| Physical RAM peak (GiB) | 26.48 | 31.94 |

- Common file metrics matched: 1290/1290.
- Monthly, quality and missing-value comparisons: PASS.
- Map tasks: 142/142.
- Reduce tasks: 3/3.
- Failed attempts: 0.
- Runtime comparison is descriptive only.
- Workloads and resource allocations are not equivalent.
- Formal performance conclusions are deferred to benchmark tasks.

### Evidence locations

- `logs/task4/t4_spark_074d3ff369b7`
- `logs/task4/t4_mapreduce_3c59ff5d4e57`
- `reports/baseline_data_profile.csv`


### Source and usage verification

Verification date: 2026-12-07.

**Yellow Taxi and Green Taxi**

- Original provider: NYC Taxi and Limousine Commission.
- Publication platform: NYC Open Data.
- Dataset identifiers: gkne-dk5s and 2np7-5jsg.
- Public access and applicable Open Data policy verified.
- Data accuracy and completeness are not guaranteed.

References:
- https://data.cityofnewyork.us/Transportation/2014-Yellow-Taxi-Trip-Data/gkne-dk5s
- https://data.cityofnewyork.us/Transportation/2014-Green-Taxi-Trip-Data/2np7-5jsg
- https://data.cityofnewyork.us/stories/s/Terms-of-Use/k9k7-3cje
- https://cityofnewyork.github.io/opendatatsm/publicpolicies.html

**Uber**

- Original provider: NYC Taxi and Limousine Commission.
- Publisher: FiveThirtyEight.
- Acquisition: Freedom of Information Law request,
  submitted on July 20, 2015.
- Six monthly CSV files from April to September 2014.
- Source schema: Date/Time, Lat, Lon, Base.
- Public source and provenance verified.
- Explicit dataset-specific license not identified.
- No unsupported license designation is assigned.

Reference:
- https://github.com/fivethirtyeight/uber-tlc-foil-response

**Research limitations**

- Public availability does not establish unrestricted
  redistribution rights.
- Preserve source attribution.
- Do not publish raw Uber records without resolving
  applicable redistribution conditions.
- The manifest and raw files remain unchanged.
- Local SHA256 verification establishes snapshot integrity,
  not identity with the authors' original research corpus.


### Acceptance status

- Computational profiling: PASS.
- Cross-engine reconciliation: PASS.
- Source metadata: VERIFIED; Uber license limitation documented.
- Task 4 overall: PASS WITH DOCUMENTED LICENSE LIMITATION.
