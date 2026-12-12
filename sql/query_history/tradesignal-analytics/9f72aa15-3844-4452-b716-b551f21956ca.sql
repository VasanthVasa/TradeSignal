SELECT
    table_name,
    column_name,
    data_type
FROM information_schema.columns
WHERE table_schema = 'tradesignal_gold'
AND table_name IN (
    'insider_analytics',
    'institutional_quarterly_positions',
    'institutional_holdings_changes',
    'institutional_return_analytics',
    'insider_clusters',
    'combined_signals',
    'dashboard_aggregations'
)
ORDER BY table_name, ordinal_position
