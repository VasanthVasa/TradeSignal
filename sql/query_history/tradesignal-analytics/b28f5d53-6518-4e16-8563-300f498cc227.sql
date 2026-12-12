SELECT year, change_type, COUNT(*) AS records
        FROM tradesignal_gold.institutional_holdings_changes
        GROUP BY year, change_type
        ORDER BY year, change_type
