CREATE EXTERNAL TABLE IF NOT EXISTS
        tradesignal_benchmarks.benchmark_partitioned (
            ticker STRING,
            trade_date DATE,
            close_price double,
            volume double
        )
        PARTITIONED BY (year INT)
        STORED AS PARQUET
        LOCATION 's3://tradesignal-data-lake-2026/temp/benchmarks/20261206T092250650691Z/partitioned/'
