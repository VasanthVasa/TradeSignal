SELECT
    upper(ticker) AS ticker,
    direction,
    count(*) AS total_events,
    count(abnormal_return_1d) AS observations_1d,
    count(abnormal_return_7d) AS observations_7d,
    count(abnormal_return_30d) AS observations_30d,
    count(abnormal_return_90d) AS observations_90d,
    avg(abnormal_return_1d) * 100 AS avg_1d_pct,
    avg(abnormal_return_7d) * 100 AS avg_7d_pct,
    avg(abnormal_return_30d) * 100 AS avg_30d_pct,
    avg(abnormal_return_90d) * 100 AS avg_90d_pct
FROM tradesignal_gold.insider_analytics
WHERE ticker IS NOT NULL
GROUP BY upper(ticker), direction
