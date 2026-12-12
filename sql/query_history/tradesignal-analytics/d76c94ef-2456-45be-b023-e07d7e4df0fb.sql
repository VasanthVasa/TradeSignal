WITH eligible AS (
    SELECT
        ticker,
        direction,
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
            PARTITION BY ticker, direction, accession
            ORDER BY transaction_id
        ) AS filing_rank
    FROM tradesignal_gold.insider_analytics
    WHERE ticker IS NOT NULL
      AND direction IN ('P', 'S')
      AND year BETWEEN '2006' AND '2026'
      AND abnormal_return_1d IS NOT NULL
      AND abnormal_return_7d IS NOT NULL
      AND abnormal_return_30d IS NOT NULL
      AND abnormal_return_90d IS NOT NULL
),
ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY ticker, direction
            ORDER BY filing_date DESC, accession DESC
        ) AS example_rank
    FROM eligible
    WHERE filing_rank = 1
),
selected AS (
    SELECT *
    FROM ranked
    WHERE example_rank <= 3
)
SELECT
    e.ticker,
    e.direction,
    e.accession,
    e.transaction_id,
    e.transaction_date,
    e.filing_date,
    e.event_date AS baseline_date,
    e.transaction_value,
    e.example_rank,
    s."close" AS baseline_close,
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
JOIN tradesignal_gold.stock_returns s
    ON e.ticker = s.ticker
    AND e.event_date = s.trade_date
WHERE s.year BETWEEN '2006' AND '2026'
