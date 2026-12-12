CREATE EXTERNAL TABLE IF NOT EXISTS
        tradesignal_benchmarks.benchmark_parquet (
            ticker STRING,
            trade_date DATE,
            close_price double,
            volume double,
            year INT
        )
        STORED AS PARQUET
        LOCATION 's3://tradesignal-data-lake-2026/temp/benchmarks/20261206T092250650691Z/parquet/'
