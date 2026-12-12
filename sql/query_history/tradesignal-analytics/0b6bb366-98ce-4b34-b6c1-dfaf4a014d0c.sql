SELECT
            ticker,
            change_type,
            year,
            COUNT(*) AS records,
            COUNT(abnormal_return_1d) AS observations_1d,
            COUNT(abnormal_return_7d) AS observations_7d,
            COUNT(abnormal_return_30d) AS observations_30d,
            COUNT(abnormal_return_90d) AS observations_90d,
            AVG(abnormal_return_1d)*100 AS mean_ar_1d_pct,
            AVG(abnormal_return_7d)*100 AS mean_ar_7d_pct,
            AVG(abnormal_return_30d)*100 AS mean_ar_30d_pct,
            AVG(abnormal_return_90d)*100 AS mean_ar_90d_pct
        FROM tradesignal_gold.institutional_return_analytics
        WHERE ticker IN (
            'AAPL','AMZN','ANET','MSFT','NVDA','TSLA'
        )
        GROUP BY ticker, change_type, year
        ORDER BY ticker, change_type, year
