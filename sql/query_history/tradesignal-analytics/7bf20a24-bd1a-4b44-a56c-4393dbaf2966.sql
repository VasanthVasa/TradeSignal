SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT ticker) AS unique_tickers,
    MIN(trade_date) AS earliest_date,
    MAX(trade_date) AS latest_date,

    COUNT(stock_return_1d) AS available_1d,
    COUNT(stock_return_7d) AS available_7d,
    COUNT(stock_return_30d) AS available_30d,
    COUNT(stock_return_90d) AS available_90d,

    COUNT(abnormal_return_1d) AS abnormal_1d,
    COUNT(abnormal_return_7d) AS abnormal_7d,
    COUNT(abnormal_return_30d) AS abnormal_30d,
    COUNT(abnormal_return_90d) AS abnormal_90d,

    COUNT_IF(
        ABS(abnormal_return_1d -
        (stock_return_1d - market_return_1d)) > 0.00000001
    ) AS formula_errors_1d,

    COUNT_IF(
        ABS(abnormal_return_7d -
        (stock_return_7d - market_return_7d)) > 0.00000001
    ) AS formula_errors_7d,

    COUNT_IF(
        ABS(abnormal_return_30d -
        (stock_return_30d - market_return_30d)) > 0.00000001
    ) AS formula_errors_30d,

    COUNT_IF(
        ABS(abnormal_return_90d -
        (stock_return_90d - market_return_90d)) > 0.00000001
    ) AS formula_errors_90d

FROM tradesignal_gold.stock_returns
