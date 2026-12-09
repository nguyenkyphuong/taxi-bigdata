CREATE EXTERNAL TABLE taxi_bigdata.trips_accepted_v1 (
`pickup_datetime` TIMESTAMP,
`pickup_latitude` DOUBLE,
`pickup_longitude` DOUBLE,
`duplicate_group_id` STRING,
`record_id` STRING,
`source_file` STRING,
`source_record_ordinal` BIGINT,
`token_count` INT,
`pickup_datetime_raw` STRING,
`pickup_latitude_raw` STRING,
`pickup_longitude_raw` STRING,
`malformed` BOOLEAN,
`label` INT,
`unknown_service` BOOLEAN,
`missing_timestamp` BOOLEAN,
`invalid_timestamp` BOOLEAN,
`out_of_scope_time` BOOLEAN,
`missing_latitude` BOOLEAN,
`missing_longitude` BOOLEAN,
`invalid_coordinate` BOOLEAN,
`zero_coordinate` BOOLEAN,
`outside_diagnostic_bbox` BOOLEAN,
`primary_quality_reason` STRING,
`exact_duplicate_count` BIGINT,
`near_duplicate_count` BIGINT
)
PARTITIONED BY (`pickup_month` STRING, `service_type` STRING)
STORED AS PARQUET
LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted'
TBLPROPERTIES ('external.table.purge'='false');

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-04', service_type='green') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-04/service_type=green';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-04', service_type='uber') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-04/service_type=uber';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-04', service_type='yellow') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-04/service_type=yellow';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-05', service_type='green') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-05/service_type=green';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-05', service_type='uber') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-05/service_type=uber';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-05', service_type='yellow') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-05/service_type=yellow';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-06', service_type='green') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-06/service_type=green';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-06', service_type='uber') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-06/service_type=uber';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-06', service_type='yellow') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-06/service_type=yellow';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-07', service_type='green') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-07/service_type=green';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-07', service_type='uber') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-07/service_type=uber';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-07', service_type='yellow') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-07/service_type=yellow';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-08', service_type='green') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-08/service_type=green';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-08', service_type='uber') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-08/service_type=uber';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-08', service_type='yellow') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-08/service_type=yellow';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-09', service_type='green') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-09/service_type=green';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-09', service_type='uber') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-09/service_type=uber';

ALTER TABLE taxi_bigdata.trips_accepted_v1 ADD PARTITION (pickup_month='2014-09', service_type='yellow') LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/accepted/pickup_month=2014-09/service_type=yellow';

CREATE EXTERNAL TABLE taxi_bigdata.trips_rejected_v1 (
`service_type` STRING,
`pickup_datetime` TIMESTAMP,
`pickup_latitude` DOUBLE,
`pickup_longitude` DOUBLE,
`duplicate_group_id` STRING,
`record_id` STRING,
`source_file` STRING,
`source_record_ordinal` BIGINT,
`token_count` INT,
`pickup_datetime_raw` STRING,
`pickup_latitude_raw` STRING,
`pickup_longitude_raw` STRING,
`malformed` BOOLEAN,
`pickup_month` STRING,
`label` INT,
`unknown_service` BOOLEAN,
`missing_timestamp` BOOLEAN,
`invalid_timestamp` BOOLEAN,
`out_of_scope_time` BOOLEAN,
`missing_latitude` BOOLEAN,
`missing_longitude` BOOLEAN,
`invalid_coordinate` BOOLEAN,
`zero_coordinate` BOOLEAN,
`outside_diagnostic_bbox` BOOLEAN,
`primary_quality_reason` STRING,
`rejected_raw_csv` STRING,
`exact_duplicate_count` BIGINT,
`near_duplicate_count` BIGINT
)
STORED AS PARQUET
LOCATION '${HDFS_URI}/taxi-bigdata/processed/task6/rejected'
TBLPROPERTIES ('external.table.purge'='false');
