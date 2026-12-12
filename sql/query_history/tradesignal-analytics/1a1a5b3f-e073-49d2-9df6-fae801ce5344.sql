CREATE EXTERNAL TABLE IF NOT EXISTS
        tradesignal_benchmarks.benchmark_csv (
            ticker STRING,
            trade_date STRING,
            close_price DOUBLE,
            volume DOUBLE,
            year INT
        )
        ROW FORMAT DELIMITED
        FIELDS TERMINATED BY ','
        STORED AS TEXTFILE
        LOCATION 's3://tradesignal-data-lake-2026/temp/benchmarks/20261206T092250650691Z/csv/'
        TBLPROPERTIES ('skip.header.line.count'='1')
