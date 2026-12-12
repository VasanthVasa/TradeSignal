SELECT
                    COUNT(*) AS records,
                    ROUND(SUM(close_price), 2) AS price_sum,
                    ROUND(AVG(close_price), 6) AS avg_price
                FROM tradesignal_benchmarks.benchmark_parquet
