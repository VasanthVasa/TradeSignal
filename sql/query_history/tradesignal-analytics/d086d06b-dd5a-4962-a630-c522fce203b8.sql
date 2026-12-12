WITH missing AS (
    SELECT ticker, event_date, filing_date
    FROM tradesignal_gold.insider_analytics
    WHERE return_status_1d IS NULL
       OR TRIM(return_status_1d) = ''
),

ticker_inventory AS (
    SELECT DISTINCT ticker
    FROM tradesignal_silver.stock_security_inventory
),

price_keys AS (
    SELECT ticker, trade_date
    FROM tradesignal_gold.stock_returns
),

diagnosis AS (
    SELECT
        CASE
            WHEN m.ticker IS NULL
                 OR TRIM(m.ticker) = ''
                THEN '01_MISSING_TICKER'

            WHEN m.event_date IS NULL
                THEN '02_MISSING_EVENT_DATE'

            WHEN t.ticker IS NULL
                THEN '03_TICKER_NOT_IN_PRICE_INVENTORY'

            WHEN p.ticker IS NULL
                THEN '04_NO_PRICE_ON_EVENT_DATE'

            ELSE '05_PRICE_EXISTS_BUT_RETURN_NOT_JOINED'
        END AS missing_reason

    FROM missing m

    LEFT JOIN ticker_inventory t
        ON m.ticker = t.ticker

    LEFT JOIN price_keys p
        ON m.ticker = p.ticker
        AND m.event_date = p.trade_date
)

SELECT
    missing_reason,
    COUNT(*) AS affected_records,
    ROUND(
        100.0 * COUNT(*) / SUM(COUNT(*)) OVER (),
        2
    ) AS percentage
FROM diagnosis
GROUP BY missing_reason
ORDER BY affected_records DESC
