
import sys
import json
import time
import boto3

from datetime import datetime, timezone
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark import StorageLevel


# ============================================================
# 1. INITIALIZE AWS GLUE AND SPARK
# ============================================================

start_time = time.time()

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session

job = Job(glue_context)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "64")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.files.maxPartitionBytes", "134217728")
spark.conf.set("spark.sql.files.openCostInBytes", "1048576")

sc.setLogLevel("WARN")

run_id = datetime.now(timezone.utc).strftime(
    "%Y%m%dT%H%M%S%fZ"
)

BUCKET = "tradesignal-data-lake-2026"

SOURCE = f"s3://{BUCKET}/temp/stock_prices/"
SILVER = f"s3://{BUCKET}/silver/stock_prices/"
BENCHMARK = f"s3://{BUCKET}/silver/market_benchmark/"

QUARANTINE = (
    f"s3://{BUCKET}/quarantine/stock_prices/{run_id}/"
)

REPORT_KEY = (
    f"reports/silver/stock_prices/{run_id}/"
    "validation_summary.json"
)

EXPECTED_FILES = 13413
EXPECTED_EMPTY_FILES = 6
EXPECTED_SOURCE_ROWS = 28380357

s3 = boto3.client("s3")

print("=" * 70, flush=True)
print("TRADESIGNAL SILVER STOCK PRICE PROCESSING", flush=True)
print("Run ID:", run_id, flush=True)
print("Spark version:", spark.version, flush=True)
print("Source:", SOURCE, flush=True)
print("=" * 70, flush=True)


# ============================================================
# 2. VALIDATE SOURCE FILE INVENTORY
# ============================================================

paginator = s3.get_paginator("list_objects_v2")

source_files = []
empty_files = []

for page in paginator.paginate(
    Bucket=BUCKET,
    Prefix="temp/stock_prices/"
):
    for obj in page.get("Contents", []):
        if obj["Key"].lower().endswith(".txt"):
            source_files.append(obj)

            if obj["Size"] == 0:
                empty_files.append(obj["Key"])

file_count = len(source_files)
empty_count = len(empty_files)

print("Total source files:", file_count, flush=True)
print("Empty source files:", empty_count, flush=True)

if file_count != EXPECTED_FILES:
    raise RuntimeError(
        f"Expected {EXPECTED_FILES} files, found {file_count}"
    )

if empty_count != EXPECTED_EMPTY_FILES:
    raise RuntimeError(
        f"Expected {EXPECTED_EMPTY_FILES} empty files, "
        f"found {empty_count}"
    )

for filename in empty_files:
    print("Known empty file:", filename, flush=True)


# ============================================================
# 3. READ ALL SOURCE FILES
# ============================================================

EXPECTED_HEADER = (
    "<TICKER>,<PER>,<DATE>,<TIME>,<OPEN>,"
    "<HIGH>,<LOW>,<CLOSE>,<VOL>,<OPENINT>"
)

raw = (
    spark.read
    .option("recursiveFileLookup", "true")
    .option("pathGlobFilter", "*.txt")
    .text(SOURCE)
    .withColumn("source_file", F.input_file_name())
    .withColumn(
        "raw_line",
        F.trim(F.regexp_replace("value", "^\ufeff", ""))
    )
    .drop("value")
    .filter(F.length("raw_line") > 0)
    .persist(StorageLevel.DISK_ONLY)
)

headers = raw.filter(
    F.col("raw_line") == EXPECTED_HEADER
)

header_stats = headers.agg(
    F.count("*").alias("header_count"),
    F.countDistinct("source_file").alias("header_files")
).first()

expected_nonempty = file_count - empty_count

if (
    header_stats["header_count"] != expected_nonempty
    or header_stats["header_files"] != expected_nonempty
):
    raise RuntimeError(
        "Unexpected source headers. "
        f"Expected {expected_nonempty}, "
        f"found {header_stats.asDict()}"
    )

print("Source header validation PASSED", flush=True)

data = (
    raw.filter(F.col("raw_line") != EXPECTED_HEADER)
    .withColumn("fields", F.split("raw_line", ",", -1))
    .withColumn("field_count", F.size("fields"))
)


# ============================================================
# 4. PARSE AND STANDARDIZE COLUMNS
# ============================================================

parsed = (
    data
    .withColumn(
        "ticker_raw",
        F.upper(F.trim(F.col("fields").getItem(0)))
    )
    .withColumn(
        "ticker",
        F.regexp_replace("ticker_raw", r"\.US$", "")
    )
    .withColumn(
        "period",
        F.trim(F.col("fields").getItem(1))
    )
    .withColumn(
        "date_raw",
        F.trim(F.col("fields").getItem(2))
    )
    .withColumn(
        "trade_date",
        F.to_date(
            F.try_to_timestamp(
                F.col("date_raw"),
                F.lit("yyyyMMdd")
            )
        )
    )
    .withColumn(
        "trade_time",
        F.trim(F.col("fields").getItem(3))
    )
)

numeric_columns = {
    "open_price": 4,
    "high_price": 5,
    "low_price": 6,
    "close_price": 7,
    "volume": 8,
    "open_interest": 9
}

for name, position in numeric_columns.items():
    parsed = parsed.withColumn(
        name,
        F.trim(F.col("fields").getItem(position))
        .cast("double")
    )

parsed = (
    parsed
    .withColumn(
        "exchange",
        F.when(
            F.lower("source_file").contains("/nasdaq"),
            "NASDAQ"
        )
        .when(
            F.lower("source_file").contains("/nyse"),
            "NYSE"
        )
        .when(
            F.lower("source_file").contains("/amex"),
            "AMEX"
        )
        .otherwise("UNKNOWN")
    )
    .withColumn(
        "security_category",
        F.when(
            F.lower("source_file").rlike(
                r"( |%20)etfs/"
            ),
            "ETF"
        )
        .when(
            F.lower("source_file").rlike(
                r"( |%20)stocks/"
            ),
            "STOCK"
        )
        .otherwise("OTHER")
    )
    .withColumn("year", F.year("trade_date"))
)


# ============================================================
# 5. RECORD-LEVEL DATA QUALITY RULES
# ============================================================

invalid_numeric = F.lit(False)

for name in numeric_columns:
    invalid_numeric = (
        invalid_numeric
        | F.col(name).isNull()
        | F.isnan(F.col(name))
        | (F.abs(F.col(name)) == float("inf"))
    )

invalid_price = (
    (F.col("open_price") <= 0)
    | (F.col("high_price") <= 0)
    | (F.col("low_price") <= 0)
    | (F.col("close_price") <= 0)
)

invalid_ohlc = (
    (F.col("high_price") < F.col("low_price"))
    | (F.col("high_price") < F.col("open_price"))
    | (F.col("high_price") < F.col("close_price"))
    | (F.col("low_price") > F.col("open_price"))
    | (F.col("low_price") > F.col("close_price"))
)

validated = (
    parsed.withColumn(
        "quality_error",
        F.when(
            F.col("field_count") != 10,
            "INVALID_COLUMN_COUNT"
        )
        .when(
            F.col("ticker_raw").isNull()
            | (F.length("ticker") == 0)
            | (~F.col("ticker_raw").endswith(".US")),
            "INVALID_TICKER"
        )
        .when(
            F.col("period").isNull()
            | (F.col("period") != "D"),
            "INVALID_PERIOD"
        )
        .when(
            F.col("trade_date").isNull()
            | (~F.col("date_raw").rlike(r"^[0-9]{8}$"))
            | (F.col("trade_date") > F.current_date()),
            "INVALID_DATE"
        )
        .when(
            F.col("trade_time").isNull()
            | (F.col("trade_time") != "000000"),
            "UNEXPECTED_DAILY_TIME"
        )
        .when(
            invalid_numeric,
            "INVALID_NUMERIC_VALUE"
        )
        .when(
            invalid_price,
            "NON_POSITIVE_PRICE"
        )
        .when(
            invalid_ohlc,
            "INVALID_OHLC"
        )
        .when(
            F.col("volume") < 0,
            "NEGATIVE_VOLUME"
        )
        .when(
            F.col("open_interest") < 0,
            "NEGATIVE_OPEN_INTEREST"
        )
        .otherwise(F.lit(None).cast("string"))
    )
    .drop("fields")
    .persist(StorageLevel.DISK_ONLY)
)

quality_counts = {
    row["quality_error"] or "VALID": row["count"]
    for row in validated.groupBy("quality_error").count().collect()
}

source_row_count = sum(quality_counts.values())
valid_count = quality_counts.get("VALID", 0)
invalid_count = source_row_count - valid_count

raw.unpersist()

print("Source records:", source_row_count, flush=True)
print("Valid records before deduplication:", valid_count, flush=True)
print("Invalid records:", invalid_count, flush=True)
print("Quality breakdown:", quality_counts, flush=True)

if source_row_count != EXPECTED_SOURCE_ROWS:
    print(
        "WARNING: Source record count differs from "
        "the earlier local inventory.",
        flush=True
    )

if valid_count == 0:
    raise RuntimeError("No valid stock price records found")

if invalid_count > 0:
    (
        validated.filter(F.col("quality_error").isNotNull())
        .write
        .mode("overwrite")
        .parquet(QUARANTINE + "invalid_records/")
    )


# ============================================================
# 6. DETECT DUPLICATES AND CONFLICTING PRICE RECORDS
# ============================================================

silver_columns = [
    "ticker_raw",
    "ticker",
    "trade_date",
    "open_price",
    "high_price",
    "low_price",
    "close_price",
    "volume",
    "open_interest",
    "period",
    "trade_time",
    "exchange",
    "security_category",
    "source_file",
    "year"
]

valid = (
    validated
    .filter(F.col("quality_error").isNull())
    .select(*silver_columns)
)

# Exact duplicates have identical market values and metadata.
# Source filename is excluded from the comparison.

comparison_columns = [
    c for c in silver_columns
    if c != "source_file"
]

deduplicated = (
    valid.groupBy(*comparison_columns)
    .agg(
        F.min("source_file").alias("source_file"),
        F.count("*").alias("occurrence_count")
    )
    .persist(StorageLevel.DISK_ONLY)
)

dedup_stats = deduplicated.agg(
    F.count("*").alias("distinct_records"),
    F.sum("occurrence_count").alias("original_records")
).first()

distinct_count = dedup_stats["distinct_records"]
duplicate_count = valid_count - distinct_count

validated.unpersist()

# Conflicting records share a ticker and date but contain
# different prices, volumes or source metadata.
# Do not arbitrarily select one of the conflicting records.

key_window = Window.partitionBy("ticker", "trade_date")

classified = (
    deduplicated
    .withColumn(
        "key_record_count",
        F.count("*").over(key_window)
    )
    .persist(StorageLevel.DISK_ONLY)
)

classification_stats = (
    classified.agg(
        F.sum(
            F.when(F.col("key_record_count") == 1, 1)
            .otherwise(0)
        ).alias("clean_records"),
        F.sum(
            F.when(F.col("key_record_count") > 1, 1)
            .otherwise(0)
        ).alias("conflicting_records")
    ).first()
)

clean_count = int(classification_stats["clean_records"])
conflict_count = int(classification_stats["conflicting_records"])

deduplicated.unpersist()

if conflict_count > 0:
    (
        classified
        .filter(F.col("key_record_count") > 1)
        .withColumn(
            "quality_error",
            F.lit("CONFLICTING_TICKER_DATE")
        )
        .write
        .mode("overwrite")
        .parquet(QUARANTINE + "conflicting_records/")
    )

clean = (
    classified
    .filter(F.col("key_record_count") == 1)
    .select(*silver_columns)
    .persist(StorageLevel.DISK_ONLY)
)

print("Exact duplicates removed:", duplicate_count, flush=True)
print("Conflicting records:", conflict_count, flush=True)
print("Clean records:", clean_count, flush=True)


# ============================================================
# 7. GENERATE DATASET STATISTICS
# ============================================================

stats = clean.agg(
    F.count("*").alias("total_records"),
    F.countDistinct("ticker").alias("unique_tickers"),
    F.min("trade_date").alias("earliest_date"),
    F.max("trade_date").alias("latest_date"),
    F.countDistinct("year").alias("total_years"),
    F.sum(
        F.when(
            F.col("year").between(2006, 2026), 1
        ).otherwise(0)
    ).alias("research_period_records")
).first().asDict()

category_stats = [
    row.asDict()
    for row in clean.groupBy("security_category").agg(
        F.count("*").alias("records"),
        F.countDistinct("ticker").alias("unique_tickers")
    ).collect()
]

year_stats = [
    row.asDict()
    for row in clean.groupBy("year")
    .count()
    .orderBy("year")
    .collect()
]

classified.unpersist()

reconciled_count = (
    clean_count
    + invalid_count
    + duplicate_count
    + conflict_count
)

if reconciled_count != source_row_count:
    raise RuntimeError(
        f"Row reconciliation failed: "
        f"{reconciled_count} != {source_row_count}"
    )

if stats["total_records"] != clean_count:
    raise RuntimeError("Clean dataset count mismatch")

print("Record reconciliation PASSED", flush=True)
print("Dataset statistics:", stats, flush=True)


# ============================================================
# 8. PREPARE SPY MARKET BENCHMARK
# ============================================================

benchmark = clean.filter(
    F.col("ticker") == "SPY"
)

benchmark_stats = benchmark.agg(
    F.count("*").alias("records"),
    F.min("trade_date").alias("earliest_date"),
    F.max("trade_date").alias("latest_date")
).first().asDict()

if benchmark_stats["records"] == 0:
    raise RuntimeError("SPY benchmark is missing")

print("SPY benchmark:", benchmark_stats, flush=True)


# ============================================================
# 9. WRITE YEAR-PARTITIONED PARQUET
# ============================================================

print("Writing Silver stock prices...", flush=True)

(
    clean.repartition(64, "year")
    .sortWithinPartitions("ticker", "trade_date")
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .partitionBy("year")
    .parquet(SILVER)
)

print("Writing SPY benchmark...", flush=True)

(
    benchmark.coalesce(1)
    .sortWithinPartitions("trade_date")
    .write
    .mode("overwrite")
    .option("compression", "snappy")
    .parquet(BENCHMARK)
)

clean.unpersist()


# ============================================================
# 10. VALIDATE WRITTEN PARQUET DATA
# ============================================================

output = spark.read.parquet(SILVER)

output_count = output.count()

benchmark_output_count = (
    spark.read.parquet(BENCHMARK).count()
)

if output_count != clean_count:
    raise RuntimeError(
        f"Silver output count mismatch: "
        f"{output_count} != {clean_count}"
    )

if benchmark_output_count != benchmark_stats["records"]:
    raise RuntimeError("Benchmark output count mismatch")


def get_parquet_inventory(prefix):
    total_bytes = 0
    total_files = 0

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                total_bytes += obj["Size"]
                total_files += 1

    return {
        "parquet_files": total_files,
        "bytes": total_bytes,
        "gib": round(total_bytes / (1024 ** 3), 4)
    }


silver_inventory = get_parquet_inventory(
    "silver/stock_prices/"
)

benchmark_inventory = get_parquet_inventory(
    "silver/market_benchmark/"
)

source_bytes = sum(
    obj["Size"] for obj in source_files
)

compression_ratio = (
    round(source_bytes / silver_inventory["bytes"], 2)
    if silver_inventory["bytes"] > 0
    else None
)


# ============================================================
# 11. SAVE DATA QUALITY AND PERFORMANCE REPORT
# ============================================================

warnings = []

if empty_count > 0:
    warnings.append("Known empty source files excluded")

if invalid_count > 0:
    warnings.append("Invalid records quarantined")

if duplicate_count > 0:
    warnings.append("Exact duplicate records removed")

if conflict_count > 0:
    warnings.append("Conflicting ticker-date records quarantined")

if source_row_count != EXPECTED_SOURCE_ROWS:
    warnings.append(
        "Source record count differs from local inventory"
    )

report = {
    "run_id": run_id,
    "status": (
        "PASSED_WITH_WARNINGS" if warnings else "PASSED"
    ),
    "spark_version": spark.version,
    "source_path": SOURCE,
    "silver_path": SILVER,
    "benchmark_path": BENCHMARK,
    "quarantine_path": QUARANTINE,
    "source_files": file_count,
    "empty_source_files": empty_count,
    "empty_file_names": empty_files,
    "source_header_count": header_stats["header_count"],
    "source_bytes": source_bytes,
    "expected_source_records": EXPECTED_SOURCE_ROWS,
    "source_records": source_row_count,
    "valid_records_before_deduplication": valid_count,
    "invalid_records": invalid_count,
    "exact_duplicates_removed": duplicate_count,
    "conflicting_records_quarantined": conflict_count,
    "clean_records": clean_count,
    "silver_output_records": output_count,
    "row_reconciliation": "PASSED",
    "quality_breakdown": quality_counts,
    "dataset_statistics": stats,
    "security_category_statistics": category_stats,
    "yearly_statistics": year_stats,
    "benchmark_statistics": benchmark_stats,
    "benchmark_output_records": benchmark_output_count,
    "silver_storage": silver_inventory,
    "benchmark_storage": benchmark_inventory,
    "raw_to_curated_size_ratio": compression_ratio,
    "partition_column": "year",
    "compression_codec": "snappy",
    "price_adjustment_method": "UNVERIFIED",
    "warnings": warnings,
    "execution_minutes": round(
        (time.time() - start_time) / 60, 2
    )
}

s3.put_object(
    Bucket=BUCKET,
    Key=REPORT_KEY,
    Body=json.dumps(
        report,
        indent=2,
        default=str
    ).encode("utf-8"),
    ContentType="application/json",
    ServerSideEncryption="AES256"
)

print("=" * 70, flush=True)
print("FINAL SILVER VALIDATION REPORT", flush=True)
print(json.dumps(report, indent=2, default=str), flush=True)
print("Report:", f"s3://{BUCKET}/{REPORT_KEY}", flush=True)
print("=" * 70, flush=True)

job.commit()

print("TRADESIGNAL SILVER STOCK PRICE JOB COMPLETED", flush=True)
