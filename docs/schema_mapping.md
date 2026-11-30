# Task 4 — Data Profiling and Schema Mapping

## 1. Dataset scope

- Period: April–September 2014.
- Services: Yellow Taxi, Green Taxi, Uber.
- CSV files: 129.
- Records: 94,958,638.
- Raw bytes: 13,546,657,761.
- Processing engine: Hadoop MapReduce.
- Deployment: single-node Colab pseudo-distributed.

## 2. Observed raw schemas

### GREEN — 20 columns

- Files: 26
- Records: 8,049,224

| Position | Source column |
|---:|---|
| 0 | `vendorid` |
| 1 | `lpep_pickup_datetime` |
| 2 | `lpep_dropoff_datetime` |
| 3 | `store_and_fwd_flag` |
| 4 | `ratecodeid` |
| 5 | `pickup_longitude` |
| 6 | `pickup_latitude` |
| 7 | `dropoff_longitude` |
| 8 | `dropoff_latitude` |
| 9 | `passenger_count` |
| 10 | `trip_distance` |
| 11 | `fare_amount` |
| 12 | `extra` |
| 13 | `mta_tax` |
| 14 | `tip_amount` |
| 15 | `tolls_amount` |
| 16 | `ehail_fee` |
| 17 | `total_amount` |
| 18 | `payment_type` |
| 19 | `trip_type` |

### UBER — 4 columns

- Files: 6
- Records: 4,534,327

| Position | Source column |
|---:|---|
| 0 | `Date/Time` |
| 1 | `Lat` |
| 2 | `Lon` |
| 3 | `Base` |

### YELLOW — 20 columns

- Files: 8
- Records: 7,681,928

| Position | Source column |
|---:|---|
| 0 | `:id` |
| 1 | `vendor_id` |
| 2 | `pickup_datetime` |
| 3 | `dropoff_datetime` |
| 4 | `passenger_count` |
| 5 | `trip_distance` |
| 6 | `pickup_longitude` |
| 7 | `pickup_latitude` |
| 8 | `store_and_fwd_flag` |
| 9 | `dropoff_longitude` |
| 10 | `dropoff_latitude` |
| 11 | `payment_type` |
| 12 | `fare_amount` |
| 13 | `mta_tax` |
| 14 | `tip_amount` |
| 15 | `tolls_amount` |
| 16 | `total_amount` |
| 17 | `imp_surcharge` |
| 18 | `extra` |
| 19 | `rate_code` |

### YELLOW — 19 columns

- Files: 89
- Records: 74,693,159

| Position | Source column |
|---:|---|
| 0 | `vendor_id` |
| 1 | `pickup_datetime` |
| 2 | `dropoff_datetime` |
| 3 | `passenger_count` |
| 4 | `trip_distance` |
| 5 | `pickup_longitude` |
| 6 | `pickup_latitude` |
| 7 | `store_and_fwd_flag` |
| 8 | `dropoff_longitude` |
| 9 | `dropoff_latitude` |
| 10 | `payment_type` |
| 11 | `fare_amount` |
| 12 | `mta_tax` |
| 13 | `tip_amount` |
| 14 | `tolls_amount` |
| 15 | `total_amount` |
| 16 | `imp_surcharge` |
| 17 | `extra` |
| 18 | `rate_code` |

## 3. Proposed common analytical schema

| Target field | Yellow | Green | Uber | Target type |
|---|---|---|---|---|
| pickup_datetime | pickup_datetime | lpep_pickup_datetime | Date/Time | Timestamp |
| pickup_latitude | pickup_latitude | pickup_latitude | Lat | Double |
| pickup_longitude | pickup_longitude | pickup_longitude | Lon | Double |
| service_type | Source constant | Source constant | Source constant | String |

Timestamp values represent historical pickup times.
Timezone semantics must be confirmed during Task 6.

Service type identifies the observed pickup provider.
The dominant-service label at region level is a separate concept.

## 4. Source-specific fields

- Yellow has two schemas: with and without `:id`.
- Green has a consistent 20-column schema.
- Uber has a consistent four-column schema.
- Uber does not provide fare, trip distance, dropoff location or passenger count.
- Source-specific fields remain unchanged in raw data.
- Observed CSV value types are not declared storage types.

## 5. Profiling rules

- Missing tokens: empty, null, none, nan, n/a, na.
- Column-level statistics cover structurally valid records.
- Pickup period: 2014-04-01 inclusive to 2014-10-01 exclusive.
- Valid latitude range: -90 to 90.
- Valid longitude range: -180 to 180.
- Zero coordinates are flagged separately.
- NYC screening bbox: latitude [40.477, 40.918], longitude [-74.261, -73.699].
- Bounding box is a screening approximation, not an exact city polygon.
- Reference: NYC Department of City Planning, Borough Boundary Water Included, Release 26C.
- Reference URL: https://s-media.nyc.gov/agencies/dcp/assets/files/pdf/data-tools/bytes/nybbwi_metadata.pdf
- This reference is modern, not a verified historical 2014 boundary.

## 6. Duplicate detection

- Duplicate candidates are detected within each service.
- Yellow: all 19 business fields, excluding optional :id.
- Green: all 20 source fields.
- Uber: all 4 source fields.
- Fields are sorted by column name before fingerprinting.
- Original CSV field values are preserved.
- Fingerprint algorithm: SHA256.
- Matching coordinates alone do not identify duplicate trips.
- Matching fingerprints indicate identical selected field values, not confirmed duplicate real-world trips.
- Malformed records are excluded from duplicate comparison and counted separately in profiling.

## 7. Measured duplicate results

| Service | Checked records | Duplicate groups | Excess candidates |
|---|---:|---:|---:|
| green | 8,049,224 | 2 | 148 |
| uber | 4,534,327 | 82,403 | 82,581 |
| yellow | 82,375,087 | 220 | 269 |

## 8. Relationship to the reference paper

Sun et al. (2018) describe MapReduce for data profiling
and Spark for data processing and classification.

The paper does not specify all data-quality rules,
duplicate keys or exact software versions.
These rules are documented implementation choices.

## 9. Handover to Task 6

- Standardise source-specific column names.
- Apply explicit timestamp and numeric data types.
- Decide how to handle missing and invalid values.
- Review duplicate candidates before removal.
- Preserve source provenance.
- Record every filtering rule and resulting row count.

No raw data was modified or deleted during Task 4.