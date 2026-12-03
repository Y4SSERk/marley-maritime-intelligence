-- OLAP cube on Gold arrivals: port x vessel type x time (month) x weather.
-- Run by transform/gold.py with Spark SQL over the temporary view `port_arrivals`.
-- CUBE computes every combination of the four dimensions, including the totals; a total
-- shows 'ALL' in place of the dimension it sums over (GROUPING() tells a total from a NULL).
SELECT
    CASE WHEN GROUPING(port_id) = 1 THEN 'ALL' ELSE port_id END                     AS port_id,
    CASE WHEN GROUPING(port_id) = 1 THEN 'All ports' ELSE MAX(port_name) END       AS port_name,
    CASE WHEN GROUPING(vessel_type) = 1 THEN 'ALL' ELSE vessel_type END             AS vessel_type,
    CASE WHEN GROUPING(arrival_month) = 1 THEN 'ALL' ELSE arrival_month END         AS arrival_month,
    CASE WHEN GROUPING(weather_condition) = 1 THEN 'ALL' ELSE weather_condition END AS weather_condition,
    GROUPING_ID(port_id, vessel_type, arrival_month, weather_condition)            AS grouping_level,
    COUNT(*)                                                                        AS arrivals,
    COUNT(DISTINCT mmsi)                                                            AS vessels,
    ROUND(AVG(duration_min), 1)                                                     AS avg_voyage_min,
    ROUND(PERCENTILE_APPROX(duration_min, 0.5), 1)                                  AS median_voyage_min,
    ROUND(AVG(dwell_min), 1)                                                        AS avg_dwell_min,
    ROUND(AVG(distance_nm), 1)                                                      AS avg_distance_nm,
    ROUND(AVG(wind_speed), 1)                                                       AS avg_wind_speed
FROM port_arrivals
GROUP BY CUBE (port_id, vessel_type, arrival_month, weather_condition)
