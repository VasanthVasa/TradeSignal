SELECT
    identity_status,
    return_status_1d,
    COUNT(*) AS total_records,
    COUNT(abnormal_return_1d) AS available_returns,
    COUNT(*) - COUNT(abnormal_return_1d) AS missing_returns,
    ROUND(
        100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
        2
    ) AS percentage
FROM tradesignal_gold.insider_analytics
GROUP BY identity_status, return_status_1d
ORDER BY total_records DESC
