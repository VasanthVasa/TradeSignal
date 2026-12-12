WITH record_counts AS (
    SELECT 'Stock Prices' AS dataset, COUNT(*) AS records
    FROM tradesignal_silver.stock_prices

    UNION ALL

    SELECT 'SEC Insider', COUNT(*)
    FROM tradesignal_silver.submission

    UNION ALL

    SELECT 'SEC Insider', COUNT(*)
    FROM tradesignal_silver.reportingowner

    UNION ALL

    SELECT 'SEC Insider', COUNT(*)
    FROM tradesignal_silver.nonderiv_trans

    UNION ALL

    SELECT 'SEC Insider', COUNT(*)
    FROM tradesignal_silver.nonderiv_holding

    UNION ALL

    SELECT 'SEC Insider', COUNT(*)
    FROM tradesignal_silver.deriv_trans

    UNION ALL

    SELECT 'SEC Insider', COUNT(*)
    FROM tradesignal_silver.deriv_holding

    UNION ALL

    SELECT 'SEC Insider', COUNT(*)
    FROM tradesignal_silver.footnotes

    UNION ALL

    SELECT 'SEC Insider', COUNT(*)
    FROM tradesignal_silver.owner_signature

    UNION ALL

    SELECT 'SEC Institutional', COUNT(*)
    FROM tradesignal_silver.submission_f47a4a0afec22603d8f563b20338e8b6

    UNION ALL

    SELECT 'SEC Institutional', COUNT(*)
    FROM tradesignal_silver.coverpage

    UNION ALL

    SELECT 'SEC Institutional', COUNT(*)
    FROM tradesignal_silver.summarypage

    UNION ALL

    SELECT 'SEC Institutional', COUNT(*)
    FROM tradesignal_silver.othermanager

    UNION ALL

    SELECT 'SEC Institutional', COUNT(*)
    FROM tradesignal_silver.othermanager2

    UNION ALL

    SELECT 'SEC Institutional', COUNT(*)
    FROM tradesignal_silver.signature

    UNION ALL

    SELECT 'SEC Institutional', COUNT(*)
    FROM tradesignal_silver.infotable
)

SELECT dataset, SUM(records) AS total_records
FROM record_counts
GROUP BY dataset

UNION ALL

SELECT 'TOTAL RECORDS', SUM(records)
FROM record_counts

ORDER BY total_records
