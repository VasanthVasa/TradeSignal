SELECT 'Stock Returns' AS dataset, COUNT(*) AS total_records
FROM tradesignal_gold.stock_returns

UNION ALL

SELECT 'Insider Analytics', COUNT(*)
FROM tradesignal_gold.insider_analytics

UNION ALL

SELECT 'Institutional Quarterly Positions', COUNT(*)
FROM tradesignal_gold.institutional_quarterly_positions

UNION ALL

SELECT 'Institutional Holdings Changes', COUNT(*)
FROM tradesignal_gold.institutional_holdings_changes

UNION ALL

SELECT 'Institutional Return Analytics', COUNT(*)
FROM tradesignal_gold.institutional_return_analytics

UNION ALL

SELECT 'Insider Clusters', COUNT(*)
FROM tradesignal_gold.insider_clusters

UNION ALL

SELECT 'Combined Signals', COUNT(*)
FROM tradesignal_gold.combined_signals

UNION ALL

SELECT 'Market Returns', COUNT(*)
FROM tradesignal_gold.market_returns

UNION ALL

SELECT 'Trading Calendar', COUNT(*)
FROM tradesignal_gold.trading_calendar

UNION ALL

SELECT 'Stock Return Coverage', COUNT(*)
FROM tradesignal_gold.stock_return_coverage

UNION ALL

SELECT 'Dashboard Aggregations', COUNT(*)
FROM tradesignal_gold.dashboard_aggregations

ORDER BY total_records DESC
