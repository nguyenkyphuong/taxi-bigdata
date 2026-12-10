-- service_totals
SELECT
                service_type,
                SUM(pickup_count) AS pickup_count,
                ROUND(
                    100.0 * SUM(pickup_count)
                    / SUM(SUM(pickup_count)) OVER (),
                    6
                ) AS service_share_pct
            FROM taxi_bigdata.monthly_pickups_v1
            GROUP BY service_type
            ORDER BY pickup_count DESC;

-- monthly_service_share
SELECT
                pickup_month,
                service_type,
                pickup_count,
                ROUND(
                    100.0 * pickup_count
                    / SUM(pickup_count) OVER (
                        PARTITION BY pickup_month
                    ),
                    6
                ) AS service_share_pct
            FROM taxi_bigdata.monthly_pickups_v1
            ORDER BY pickup_month, service_type;

-- peak_pickup_days
WITH ranked AS (
                SELECT
                    pickup_date,
                    service_type,
                    pickup_count,
                    DENSE_RANK() OVER (
                        PARTITION BY service_type
                        ORDER BY pickup_count DESC
                    ) AS ranking
                FROM taxi_bigdata.daily_pickups_v1
            )
            SELECT pickup_date, service_type, pickup_count
            FROM ranked
            WHERE ranking = 1
            ORDER BY service_type, pickup_date;

-- regional_dominance
WITH ranked AS (
                SELECT
                    pickup_month,
                    region_id,
                    service_type,
                    pickup_count,
                    DENSE_RANK() OVER (
                        PARTITION BY pickup_month, region_id
                        ORDER BY pickup_count DESC
                    ) AS ranking
                FROM taxi_bigdata.region_statistics_v1
            ),
            leaders AS (
                SELECT
                    pickup_month,
                    region_id,
                    CASE
                        WHEN COUNT(*) > 1 THEN 'TIE'
                        ELSE MAX(service_type)
                    END AS dominant_service
                FROM ranked
                WHERE ranking = 1
                GROUP BY pickup_month, region_id
            )
            SELECT
                pickup_month,
                dominant_service,
                COUNT(*) AS region_count
            FROM leaders
            GROUP BY pickup_month, dominant_service
            ORDER BY pickup_month, dominant_service;