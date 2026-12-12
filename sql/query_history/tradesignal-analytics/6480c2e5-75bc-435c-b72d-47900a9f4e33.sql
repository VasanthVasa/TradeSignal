WITH examples AS (
    SELECT
        ticker,
        accession,
        transaction_id,
        transaction_date,
        filing_date,
        event_date,
        transaction_value,
        abnormal_return_1d,
        abnormal_return_7d,
        abnormal_return_30d,
        abnormal_return_90d,
        ROW_NUMBER() OVER (
            PARTITION BY accession
            ORDER BY transaction_id
        ) AS rn
    FROM tradesignal_gold.insider_analytics
    WHERE ticker = 'ANET'
      AND direction IN ('S', 'SALE')
      AND year BETWEEN '2020' AND '2025'
      AND abnormal_return_1d IS NOT NULL
      AND abnormal_return_7d IS NOT NULL
      AND abnormal_return_30d IS NOT NULL
      AND abnormal_return_90d IS NOT NULL
),
selected AS (
    SELECT *
    FROM examples
    WHERE rn = 1
    ORDER BY filing_date DESC, accession
    LIMIT 3
)
SELECT
    e.ticker,
    e.accession,
    e.transaction_id,
    e.transaction_date,
    e.filing_date,
    e.event_date AS baseline_date,
    e.transaction_value,
    s.close_price AS baseline_close,
    s.target_date_1d,
    s.future_close_1d,
    ROUND(e.abnormal_return_1d * 100, 4) AS abnormal_1d_pct,
    s.target_date_7d,
    s.future_close_7d,
    ROUND(e.abnormal_return_7d * 100, 4) AS abnormal_7d_pct,
    s.target_date_30d,
    s.future_close_30d,
    ROUND(e.abnormal_return_30d * 100, 4) AS abnormal_30d_pct,
    s.target_date_90d,
    s.future_close_90d,
    ROUND(e.abnormal_return_90d * 100, 4) AS abnormal_90d_pct
FROM selected e
LEFT JOIN tradesignal_gold.stock_returns s
    ON e.ticker = s.ticker
    AND e.event_date = s.trade_date
    AND s.year BETWEEN '2020' AND '2026'
ORDER BY e.filing_date DESC
