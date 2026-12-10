# Taxi Big Data — Task 9a

## 1. Research scope

This experiment examines Yellow Taxi, Green Taxi and
Uber pickups from April to September 2014.

The accepted research snapshot contains
92,982,150 records.

The supplemental 2015 analysis is excluded.

All results are descriptive and refer to the observed
research dataset, not the complete NYC taxi market.

## 2. Methodology

- Hadoop HDFS stores the research snapshot.
- Spark DataFrame performs distributed aggregation.
- Hadoop MapReduce independently validates regional aggregation.
- Hive Metastore manages external table metadata.
- Spark SQL executes analytical queries.
- Geographic mapping uses point-in-polygon with STRtree.
- Spatial regions use the validated Task 9 grid.
- Exact and near duplicates remain in the accepted snapshot.
- Full analytics do not use sampling.

## 3. Temporal analysis

### Monthly pickup counts

| pickup_month   |      yellow |       green |             uber |
|:---------------|------------:|------------:|-----------------:|
| 2014-04        | 1.43217e+07 | 1.30684e+06 | 564516           |
| 2014-05        | 1.44216e+07 | 1.41866e+06 | 652435           |
| 2014-06        | 1.34495e+07 | 1.33502e+06 | 663844           |
| 2014-07        | 1.27559e+07 | 1.27129e+06 | 796121           |
| 2014-08        | 1.23527e+07 | 1.34288e+06 | 829275           |
| 2014-09        | 1.31117e+07 | 1.36003e+06 |      1.02814e+06 |

### Monthly pickup share (%)

| pickup_month   |   yellow |   green |   uber |
|:---------------|---------:|--------:|-------:|
| 2014-04        |    88.44 |    8.07 |   3.49 |
| 2014-05        |    87.44 |    8.6  |   3.96 |
| 2014-06        |    87.06 |    8.64 |   4.3  |
| 2014-07        |    86.05 |    8.58 |   5.37 |
| 2014-08        |    85.05 |    9.25 |   5.71 |
| 2014-09        |    84.59 |    8.77 |   6.63 |

### April-to-September pickup change (%)

| service_type   |   Change_pct |
|:---------------|-------------:|
| yellow         |        -8.45 |
| green          |         4.07 |
| uber           |        82.13 |

Uber pickup counts increased in each observed month.

Yellow Taxi remained the largest service by total
pickup volume, while its monthly pickup share declined.

The observed changes do not establish a causal
substitution relationship between services.

## 4. Regional dominance

A service is dominant when its pickup count exceeds
that of every other service in an active month-region.

Equal maximum counts are classified as TIE.

### Dominance share among active regions (%)

| pickup_month   |   yellow |   green |   uber |   TIE |
|:---------------|---------:|--------:|-------:|------:|
| 2014-04        |    41.13 |   36.8  |  16.22 |  5.85 |
| 2014-05        |    38.78 |   37.19 |  17.26 |  6.77 |
| 2014-06        |    36.12 |   37.32 |  19.91 |  6.65 |
| 2014-07        |    33.53 |   32.61 |  26.87 |  6.99 |
| 2014-08        |    29.8  |   30.85 |  32.35 |  7    |
| 2014-09        |    28.8  |   29.99 |  34.5  |  6.71 |

Uber had the largest share of uniquely dominated
active regions in August and September.

This contrasts with its much smaller overall
pickup-volume share.

Regional dominance and pickup share measure different
properties of service activity.

Each active region has equal weight regardless of its
pickup volume. Low-support regions may therefore have
a disproportionate influence on this metric.

## 5. Geographic distribution

### Borough pickup counts

| area_id       |          yellow |            green |             uber |
|:--------------|----------------:|-----------------:|-----------------:|
| Staten Island |   976           |   1105           |   1034           |
| UNMAPPED      | 97717           |   7417           | 122433           |
| Bronx         | 56017           | 648259           |  31584           |
| Brooklyn      |     1.94619e+06 |      2.68175e+06 | 593595           |
| Queens        |     4.48064e+06 |      2.28426e+06 | 342224           |
| Manhattan     |     7.38316e+07 |      2.41192e+06 |      3.44346e+06 |

### Within-borough service share (%)

| area_id       |   yellow |   green |   uber |
|:--------------|---------:|--------:|-------:|
| Staten Island |    31.33 |   35.47 |  33.19 |
| UNMAPPED      |    42.94 |    3.26 |  53.8  |
| Bronx         |     7.61 |   88.1  |   4.29 |
| Brooklyn      |    37.27 |   51.36 |  11.37 |
| Queens        |    63.04 |   32.14 |   4.82 |
| Manhattan     |    92.65 |    3.03 |   4.32 |

Yellow Taxi leads pickup volume in Manhattan and Queens.

Green Taxi leads in Brooklyn, Bronx and Staten Island.

Staten Island has comparatively few observations and
requires cautious interpretation.

### Geographic mapping coverage

|           | geographic_level   |   records |   unmapped |   ambiguous |   mapped |   mapping_pct |
|:----------|:-------------------|----------:|-----------:|------------:|---------:|--------------:|
| taxi_zone | taxi_zone          |  92982150 |     190929 |           1 | 92791220 |       99.7947 |
| borough   | borough            |  92982150 |     227567 |           0 | 92754583 |       99.7553 |

### Unmapped borough rate by service (%)

| service_type   |   Unmapped_pct |
|:---------------|---------------:|
| yellow         |           0.12 |
| green          |           0.09 |
| uber           |           2.7  |

Unmapped and ambiguous records are retained in the
accounting totals.

Their presence does not independently establish
invalid GPS coordinates.

## 6. Top five taxi zones

### Yellow Taxi

|   area_id | zone                  | borough   |   pickup_count |
|----------:|:----------------------|:----------|---------------:|
|       237 | Upper East Side South | Manhattan |        2886560 |
|       161 | Midtown Center        | Manhattan |        2785807 |
|       162 | Midtown East          | Manhattan |        2733783 |
|        79 | East Village          | Manhattan |        2700635 |
|       170 | Murray Hill           | Manhattan |        2681602 |

### Green Taxi

|   area_id | zone                      | borough   |   pickup_count |
|----------:|:--------------------------|:----------|---------------:|
|       255 | Williamsburg (North Side) | Brooklyn  |         423250 |
|         7 | Astoria                   | Queens    |         399781 |
|        74 | East Harlem North         | Manhattan |         389553 |
|        41 | Central Harlem            | Manhattan |         379685 |
|        75 | East Harlem South         | Manhattan |         342695 |

### Uber

|   area_id | zone                 | borough   |   pickup_count |
|----------:|:---------------------|:----------|---------------:|
|       161 | Midtown Center       | Manhattan |         176800 |
|       234 | Union Sq             | Manhattan |         146838 |
|       231 | TriBeCa/Civic Center | Manhattan |         140461 |
|        79 | East Village         | Manhattan |         125652 |
|       249 | West Village         | Manhattan |         110892 |

Yellow Taxi and Uber have all five leading taxi zones
in Manhattan.

Green Taxi shows a different spatial distribution,
with leading zones in Brooklyn and Queens.

The geographic boundaries are retrospective mappings,
not verified historical 2014 boundaries.

## 7. Manhattan heatmap analysis

### Manhattan pickups on selected dates

| pickup_date   |   uber |   yellow |
|:--------------|-------:|---------:|
| 2014-04-15    |  17334 |   439441 |
| 2014-09-16    |  28853 |   409846 |

### Occupied spatial bins

| pickup_date   |   uber |   yellow |
|:--------------|-------:|---------:|
| 2014-04-15    |   6256 |    12960 |
| 2014-09-16    |   7954 |    12396 |

The heatmaps use:

- Representative dates: 15 April and 16 September 2014.
- Both dates are Tuesdays.
- CRS: EPSG:32618.
- Grid cells: 50 x 50 metres.
- Gaussian sigma: 100 metres.
- Shared geographic extent.
- Shared absolute linear and logarithmic colour scales.

Yellow Taxi exhibits substantially greater absolute
pickup density on both dates.

Uber shows increased pickup volume and more occupied
spatial bins on the September observation date.

These are two-date comparisons, not estimates of
growth across the entire six-month period.

The heatmaps are an approximate methodological
replication of the paper's visual analysis, rather
than an exact reproduction of its map rendering.

## 8. Cross-engine validation

Spark and MapReduce independently processed
92,982,150 accepted records.

All 508,403 regional keys
and their pickup counts matched.

Missing keys, extra keys and count mismatches were zero.

See [output_equivalence.md](output_equivalence.md).

## 9. Research limitations

- Observed pickup share is not complete market share.
- Service volumes are highly imbalanced.
- Regional dominance is sensitive to low-support regions.
- Active region populations may change between months.
- Geographic boundaries are retrospective.
- Exact paper heatmap dates and rendering parameters
  are not verified.
- Heatmap smoothing introduces visual boundary spillover.
- Only two representative days are used for heatmaps.
- No causal relationship is established.
- Engine execution durations are not formal benchmarks.
- No machine-learning evaluation has been performed.

## 10. Figures

- [01_daily_pickup_trends](figures/task9a/01_daily_pickup_trends.png)
- [02_monthly_pickup_counts](figures/task9a/02_monthly_pickup_counts.png)
- [03_monthly_service_share](figures/task9a/03_monthly_service_share.png)
- [04_regional_dominance](figures/task9a/04_regional_dominance.png)
- [05_borough_distribution](figures/task9a/05_borough_distribution.png)
- [06_taxi_zone_distribution](figures/task9a/06_taxi_zone_distribution.png)
- [07_manhattan_heatmaps](figures/task9a/07_manhattan_heatmaps.png)
- [08_manhattan_heatmaps_log](figures/task9a/08_manhattan_heatmaps_log.png)

## 11. Conclusion

The experiment establishes reproducible descriptive
analytics and full Spark–MapReduce regional output
equivalence for the accepted research snapshot.

The results demonstrate that overall pickup share
does not necessarily correspond to local spatial
dominance.

Further research should examine region support,
class imbalance, geographic uncertainty and temporal
generalisation before predictive modelling.

## 12. Reproducibility

- Run ID: task9a_cb811c1e19f7
- Analytics specification: 728e9f3961e837b00bb5f5516d5f92991b92ab185db347c6ab40f889e8e1a184
- Geography fingerprint: c919a5d6840f57001392deccda90110bb24e4f365b826866af8960c9b5c45e02
