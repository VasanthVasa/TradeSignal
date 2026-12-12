SELECT DISTINCT
    cusip,
    UPPER("provisional_ticker") AS ticker
FROM tradesignal_silver.cusip_provisional_price_mapping
WHERE UPPER("provisional_ticker") IN ('AAPL', 'AMZN', 'ANET', 'MSFT', 'NVDA', 'TSLA')
  AND cusip IS NOT NULL
