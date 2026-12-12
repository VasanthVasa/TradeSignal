SELECT
                    COUNT(*) AS records,

                    COUNT(close_price)
                        AS valid_prices,

                    COUNT_IF(close_price IS NULL)
                        AS null_prices,

                    SUM(
                        CAST(
                            close_price
                            AS DECIMAL(30,8)
                        )
                    ) AS decimal_price_sum,

                    AVG(
                        CAST(
                            close_price
                            AS DECIMAL(30,8)
                        )
                    ) AS decimal_average_price

                FROM tradesignal_benchmarks.benchmark_partitioned

                WHERE year = 2025
