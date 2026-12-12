SELECT ticker, trade_date, close_price, volume
        FROM tradesignal_silver.stock_prices
        WHERE year IN ('2024','2025','2026')
          AND ticker IN (
            'AAPL','AMZN','ANET','MSFT','NVDA','TSLA','SPY'
          )
        ORDER BY ticker, trade_date
