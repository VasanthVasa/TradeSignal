WITH validation AS (

    SELECT 'stock_returns' AS dataset,
           28380310 AS expected_records,
           COUNT(*) AS actual_records
    FROM tradesignal_gold.stock_returns

    UNION ALL

    SELECT 'market_returns', 5477, COUNT(*)
    FROM tradesignal_gold.market_returns

    UNION ALL

    SELECT 'trading_calendar', 5477, COUNT(*)
    FROM tradesignal_gold.trading_calendar

    UNION ALL

    SELECT 'stock_return_coverage', 21, COUNT(*)
    FROM tradesignal_gold.stock_return_coverage

    UNION ALL

    SELECT 'insider_analytics', 3278000, COUNT(*)
    FROM tradesignal_gold.insider_analytics

    UNION ALL

    SELECT 'institutional_quarterly_positions',
           71617709, COUNT(*)
    FROM tradesignal_gold.institutional_quarterly_positions

    UNION ALL

    SELECT 'institutional_holdings_changes',
           74438655, COUNT(*)
    FROM tradesignal_gold.institutional_holdings_changes

    UNION ALL

    SELECT 'institutional_return_analytics',
           74438655, COUNT(*)
    FROM tradesignal_gold.institutional_return_analytics

    UNION ALL

    SELECT 'insider_clusters', 853860, COUNT(*)
    FROM tradesignal_gold.insider_clusters

    UNION ALL

    SELECT 'combined_signals', 126097, COUNT(*)
    FROM tradesignal_gold.combined_signals

    UNION ALL

    SELECT 'dashboard_aggregations', 140, COUNT(*)
    FROM tradesignal_gold.dashboard_aggregations
)

SELECT
    dataset,
    expected_records,
    actual_records,
    actual_records - expected_records AS difference,
    CASE
        WHEN actual_records = expected_records
        THEN 'PASSED'
        ELSE 'FAILED'
    END AS validation_status
FROM validation
ORDER BY dataset
