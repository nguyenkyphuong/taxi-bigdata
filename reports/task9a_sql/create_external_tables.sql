CREATE TABLE IF NOT EXISTS taxi_bigdata.daily_pickups_v1
USING PARQUET
LOCATION '${HDFS_URI}/taxi-bigdata/features/task9a/daily_pickups'
TBLPROPERTIES ('external.table.purge' = 'false');

CREATE TABLE IF NOT EXISTS taxi_bigdata.monthly_pickups_v1
USING PARQUET
LOCATION '${HDFS_URI}/taxi-bigdata/features/task9a/monthly_pickups'
TBLPROPERTIES ('external.table.purge' = 'false');

CREATE TABLE IF NOT EXISTS taxi_bigdata.region_statistics_v1
USING PARQUET
LOCATION '${HDFS_URI}/taxi-bigdata/features/task9a/region_statistics'
TBLPROPERTIES ('external.table.purge' = 'false');
