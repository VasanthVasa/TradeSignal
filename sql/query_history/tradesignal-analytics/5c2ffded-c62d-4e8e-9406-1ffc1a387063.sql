SELECT
    'CSV' AS dataset,
    COUNT(*) AS total_records,
    COUNT(close_price) AS valid_prices,
    COUNT_IF(close_price IS NULL) AS null_prices,
    MIN(close_price) AS min_price,
    MAX(close_price) AS max_price,
    SUM(close_price) AS total_price,
    AVG(close_price) AS average_price,
    SUM(CAST(close_price AS DECIMAL(30,8)))
        AS exact_decimal_sum
FROM tradesignal_benchmarks.benchmark_csv

UNION ALL

SELECT
    'PARQUET' AS dataset,
    COUNT(*) AS total_records,
    COUNT(close_price) AS valid_prices,
    COUNT_IF(close_price IS NULL) AS null_prices,
    MIN(close_price) AS min_price,
    MAX(close_price) AS max_price,
    SUM(close_price) AS total_price,
    AVG(close_price) AS average_price,
    SUM(CAST(close_price AS DECIMAL(30,8)))
        AS exact_decimal_sum
FROM tradesignal_benchmarks.benchmark_parquet

UNION ALL

SELECT
    'PARTITIONED' AS dataset,
    COUNT(*) AS total_records,
    COUNT(close_price) AS valid_prices,
    COUNT_IF(close_price IS NULL) AS null_prices,
    MIN(close_price) AS min_price,
    MAX(close_price) AS max_price,
    SUM(close_price) AS total_price,
    AVG(close_price) AS average_price,
    SUM(CAST(close_price AS DECIMAL(30,8)))
        AS exact_decimal_sum
FROM tradesignal_benchmarks.benchmark_partitioned
