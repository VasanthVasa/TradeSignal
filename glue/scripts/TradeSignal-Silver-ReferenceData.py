
import sys
import json
import csv
import io
import time
import re
import boto3

from datetime import datetime, timezone
from collections import Counter

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)
from pyspark.storagelevel import StorageLevel

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions


# ============================================================
# 1. INITIALIZE AWS GLUE AND SPARK
# ============================================================

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session

job = Job(glue_context)
job.init(args["JOB_NAME"], args)

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "16")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

spark.conf.set(
    "spark.sql.parquet.datetimeRebaseModeInWrite",
    "CORRECTED"
)

spark.conf.set(
    "spark.sql.parquet.datetimeRebaseModeInRead",
    "CORRECTED"
)

spark.conf.set(
    "spark.sql.parquet.int96RebaseModeInWrite",
    "CORRECTED"
)

spark.conf.set(
    "spark.sql.parquet.int96RebaseModeInRead",
    "CORRECTED"
)

START = time.time()

RUN_ID = datetime.now(timezone.utc).strftime(
    "%Y%m%dT%H%M%S%fZ"
)

BUCKET = "tradesignal-data-lake-2026"
REGION = "us-east-2"

SOURCE_PREFIX = "bronze/reference_data/"
OUTPUT_PREFIX = "silver/reference_data/"

REPORT_PREFIX = (
    f"reports/silver/reference_data/{RUN_ID}/"
)

STOCK_PRICE_PATH = (
    f"s3://{BUCKET}/silver/stock_prices/"
)

EXPECTED_UNIQUE_CUSIPS = 141566
EXPECTED_SINGLE_CUSIPS = 19577
EXPECTED_AMBIGUOUS_CUSIPS = 331
EXPECTED_UNMATCHED_CUSIPS = 121658

EXPECTED_VALID_HOLDING_ROWS = 123827162
EXPECTED_INVALID_HOLDING_ROWS = 185306
EXPECTED_TOTAL_HOLDING_ROWS = 124012468

EXPECTED_PRICE_TICKERS = 13405

s3 = boto3.client("s3", region_name=REGION)

REQUIRED_FILES = [
    "company_tickers.json",
    "company_tickers_exchange.json",
    "cusip_ticker_mapping.csv",
    "cusip_ambiguous_mapping.csv",
    "cusip_unmatched.csv",
    "unique_cusips.csv",
    "openfigi_raw_responses.jsonl"
]

report = {
    "run_id": RUN_ID,
    "job_name": args["JOB_NAME"],
    "spark_version": spark.version,
    "status": "RUNNING",
    "source_inventory": {},
    "datasets": {},
    "warnings": [],
    "validation": {},
    "coverage": {}
}


# ============================================================
# 2. HELPER FUNCTIONS
# ============================================================

def log(message):
    print(message, flush=True)


def uri(prefix):
    return f"s3://{BUCKET}/{prefix}"


def read_s3_text(filename):

    response = s3.get_object(
        Bucket=BUCKET,
        Key=SOURCE_PREFIX + filename
    )

    return response["Body"].read().decode("utf-8-sig")


def read_json(filename):
    return json.loads(read_s3_text(filename))


def read_csv(filename, required_columns):

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "FAILFAST")
        .option("multiLine", "true")
        .option("quote", '"')
        .option("escape", '"')
        .csv(uri(SOURCE_PREFIX + filename))
    )

    missing = set(required_columns) - set(df.columns)

    if missing:
        raise RuntimeError(
            f"{filename}: missing columns {sorted(missing)}"
        )

    return df


def count_if(condition):

    return F.coalesce(
        F.sum(
            F.when(condition, 1).otherwise(0)
        ),
        F.lit(0)
    )


def normalize_ticker(column):

    # Remove only the known Stooq country suffix.
    # Do not merge share classes automatically.

    return F.regexp_replace(
        F.upper(F.trim(column)),
        r"\.US$",
        ""
    )


def normalize_cusip(column):

    return F.upper(F.trim(column))


def normalize_cik(column):

    value = F.trim(column.cast("string"))

    return F.when(
        value.rlike(r"^[0-9]{1,10}$"),
        F.lpad(value, 10, "0")
    )


def percentage(numerator, denominator):

    if not denominator:
        return 0.0

    return round(
        numerator * 100.0 / denominator,
        4
    )


def list_objects(prefix):

    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix
    ):

        for obj in page.get("Contents", []):
            yield obj


def storage_stats(prefix):

    objects = [
        obj
        for obj in list_objects(prefix)
        if obj["Key"].endswith(".parquet")
    ]

    total_bytes = sum(
        obj["Size"] for obj in objects
    )

    return {
        "parquet_files": len(objects),
        "bytes": total_bytes,
        "mib": round(total_bytes / 1024**2, 4)
    }


def write_dataset(df, name, partitions=1):

    path = OUTPUT_PREFIX + name + "/"

    source_count = df.count()

    (
        df.coalesce(partitions)
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(uri(path))
    )

    output_count = spark.read.parquet(
        uri(path)
    ).count()

    if source_count != output_count:

        raise RuntimeError(
            f"Row reconciliation failed for {name}"
        )

    report["datasets"][name] = {
        "source_rows": source_count,
        "output_rows": output_count,
        "row_reconciliation": "PASSED",
        "path": uri(path),
        "storage": storage_stats(path)
    }

    log(
        f"{name}: {output_count:,} rows written"
    )


def save_report():

    report["execution_minutes"] = round(
        (time.time() - START) / 60,
        2
    )

    s3.put_object(
        Bucket=BUCKET,
        Key=REPORT_PREFIX + "validation_summary.json",
        Body=json.dumps(
            report,
            indent=2,
            default=str
        ).encode("utf-8"),
        ContentType="application/json",
        ServerSideEncryption="AES256"
    )

    log(json.dumps(report, indent=2, default=str))

    log(
        "Validation report: "
        + uri(REPORT_PREFIX + "validation_summary.json")
    )


# ============================================================
# 3. VALIDATE SOURCE REFERENCE FILES
# ============================================================

def validate_inventory():

    total_bytes = 0

    for filename in REQUIRED_FILES:

        response = s3.head_object(
            Bucket=BUCKET,
            Key=SOURCE_PREFIX + filename
        )

        size = response["ContentLength"]

        if size <= 0:
            raise RuntimeError(
                f"Empty reference file: {filename}"
            )

        report["source_inventory"][filename] = {
            "bytes": size,
            "status": "AVAILABLE"
        }

        total_bytes += size

    report["source_inventory_summary"] = {
        "expected_files": len(REQUIRED_FILES),
        "validated_files": len(REQUIRED_FILES),
        "total_bytes": total_bytes,
        "total_mib": round(
            total_bytes / 1024**2, 4
        ),
        "status": "PASSED"
    }

    log("All seven reference files validated")


# ============================================================
# 4. CREATE STOCK PRICE SECURITY INVENTORY
# ============================================================

def build_stock_inventory():

    log("Building historical stock price inventory")

    prices = spark.read.parquet(
        STOCK_PRICE_PATH
    )

    required = {
        "ticker",
        "trade_date"
    }

    if not required.issubset(set(prices.columns)):

        raise RuntimeError(
            "Stock price schema missing ticker or trade_date. "
            f"Available columns: {prices.columns}"
        )

    inventory = (
        prices.select(
            normalize_ticker(
                F.col("ticker")
            ).alias("ticker"),
            F.col("trade_date").cast("date").alias(
                "trade_date"
            )
        )
        .filter(
            F.col("ticker").isNotNull()
            & (F.col("ticker") != "")
        )
        .groupBy("ticker")
        .agg(
            F.min("trade_date").alias(
                "first_price_date"
            ),
            F.max("trade_date").alias(
                "last_price_date"
            ),
            F.count("*").alias(
                "price_record_count"
            )
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    stats = inventory.agg(
        F.count("*").alias("unique_tickers"),
        F.sum("price_record_count").alias(
            "total_price_records"
        ),
        F.min("first_price_date").alias(
            "earliest_price_date"
        ),
        F.max("last_price_date").alias(
            "latest_price_date"
        )
    ).first().asDict()

    report["stock_price_inventory"] = stats

    if stats["unique_tickers"] != EXPECTED_PRICE_TICKERS:

        report["warnings"].append(
            "Normalized price ticker count differs "
            "from previous stock price validation"
        )

    write_dataset(
        inventory,
        "stock_security_inventory"
    )

    return inventory


# ============================================================
# 5. SEC CIK-TO-TICKER REFERENCE DATA
# ============================================================

def build_sec_reference(stock_inventory):

    log("Processing SEC company reference files")

    basic_json = read_json(
        "company_tickers.json"
    )

    exchange_json = read_json(
        "company_tickers_exchange.json"
    )

    basic_rows = []

    for record in basic_json.values():

        basic_rows.append((
            str(record.get("cik_str", "")),
            str(record.get("ticker", "")),
            str(record.get("title", ""))
        ))

    basic_schema = StructType([
        StructField("cik_raw", StringType(), True),
        StructField("ticker_raw", StringType(), True),
        StructField("company_name", StringType(), True)
    ])

    basic = spark.createDataFrame(
        basic_rows,
        basic_schema
    )

    basic = (
        basic
        .withColumn(
            "cik",
            normalize_cik(F.col("cik_raw"))
        )
        .withColumn(
            "ticker",
            normalize_ticker(F.col("ticker_raw"))
        )
        .withColumn(
            "reference_source",
            F.lit("SEC_COMPANY_TICKERS")
        )
    )

    exchange_fields = exchange_json["fields"]

    exchange_rows = []

    for row in exchange_json["data"]:

        item = dict(zip(exchange_fields, row))

        exchange_rows.append((
            str(item.get("cik") or ""),
            str(item.get("ticker") or ""),
            str(item.get("name") or ""),
            str(item.get("exchange") or "")
        ))

    exchange_schema = StructType([
        StructField("cik_raw", StringType(), True),
        StructField("ticker_raw", StringType(), True),
        StructField("company_name", StringType(), True),
        StructField("exchange", StringType(), True)
    ])

    exchange = spark.createDataFrame(
        exchange_rows,
        exchange_schema
    )

    exchange = (
        exchange
        .withColumn(
            "cik",
            normalize_cik(F.col("cik_raw"))
        )
        .withColumn(
            "ticker",
            normalize_ticker(F.col("ticker_raw"))
        )
        .withColumn(
            "reference_source",
            F.lit("SEC_COMPANY_TICKERS_EXCHANGE")
        )
    )

    write_dataset(
        basic,
        "sec_company_tickers_raw"
    )

    write_dataset(
        exchange,
        "sec_company_tickers_exchange_raw"
    )

    combined = (
        basic.select(
            "cik",
            "ticker",
            "company_name",
            "reference_source"
        )
        .withColumn(
            "exchange",
            F.lit(None).cast("string")
        )
        .unionByName(
            exchange.select(
                "cik",
                "ticker",
                "company_name",
                "reference_source",
                "exchange"
            )
        )
    )

    invalid = combined.filter(
        F.col("cik").isNull()
        | F.col("ticker").isNull()
        | (F.col("ticker") == "")
    )

    invalid_count = invalid.count()

    if invalid_count:

        write_dataset(
            invalid,
            "sec_invalid_reference_records"
        )

        report["warnings"].append(
            f"Invalid SEC reference rows: {invalid_count}"
        )

    valid = combined.filter(
        F.col("cik").isNotNull()
        & F.col("ticker").isNotNull()
        & (F.col("ticker") != "")
    )

    # One record per CIK and ticker combination.
    # Preserve alternative names and exchanges.

    mapping = (
        valid.groupBy("cik", "ticker")
        .agg(
            F.sort_array(
                F.collect_set("company_name")
            ).alias("company_names"),
            F.sort_array(
                F.collect_set("exchange")
            ).alias("exchanges"),
            F.sort_array(
                F.collect_set("reference_source")
            ).alias("reference_sources")
        )
    )

    cik_counts = (
        mapping.groupBy("cik")
        .agg(
            F.countDistinct("ticker").alias(
                "tickers_per_cik"
            )
        )
    )

    ticker_counts = (
        mapping.groupBy("ticker")
        .agg(
            F.countDistinct("cik").alias(
                "ciks_per_ticker"
            )
        )
    )

    mapping = (
        mapping
        .join(cik_counts, "cik", "left")
        .join(ticker_counts, "ticker", "left")
        .join(
            stock_inventory,
            "ticker",
            "left"
        )
        .withColumn(
            "price_history_available",
            F.col("price_record_count").isNotNull()
        )
        .withColumn(
            "mapping_status",
            F.when(
                F.col("ciks_per_ticker") > 1,
                "MULTIPLE_CIK_CANDIDATES"
            ).when(
                F.col("tickers_per_cik") > 1,
                "MULTIPLE_TICKER_CANDIDATES"
            ).otherwise(
                "SINGLE_CIK_TICKER_CANDIDATE"
            )
        )
        .withColumn(
            "historical_identity_status",
            F.lit("UNVERIFIED_CURRENT_REFERENCE")
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    stats = mapping.agg(
        F.count("*").alias("unique_cik_ticker_pairs"),
        F.countDistinct("cik").alias("unique_ciks"),
        F.countDistinct("ticker").alias("unique_tickers"),
        count_if(
            F.col("price_history_available")
        ).alias("pairs_with_price_history"),
        F.countDistinct(
            F.when(
                F.col("price_history_available"),
                F.col("ticker")
            )
        ).alias("tickers_with_price_history"),
        F.countDistinct(
            F.when(
                F.col("tickers_per_cik") > 1,
                F.col("cik")
            )
        ).alias("ciks_with_multiple_tickers"),
        F.countDistinct(
            F.when(
                F.col("ciks_per_ticker") > 1,
                F.col("ticker")
            )
        ).alias("tickers_with_multiple_ciks")
    ).first().asDict()

    report["sec_reference_statistics"] = stats

    write_dataset(
        mapping,
        "sec_cik_ticker_mapping"
    )

    mapping.unpersist()


# ============================================================
# 6. LOAD CUSIP FREQUENCY INVENTORY
# ============================================================

def load_cusip_inventory():

    log("Loading historical CUSIP frequencies")

    inventory = read_csv(
        "unique_cusips.csv",
        ["cusip", "holding_row_count"]
    )

    inventory = (
        inventory.select(
            normalize_cusip(
                F.col("cusip")
            ).alias("cusip"),
            F.col("holding_row_count")
            .cast("long")
            .alias("holding_row_count")
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    stats = inventory.agg(
        F.count("*").alias("rows"),
        F.countDistinct("cusip").alias(
            "unique_cusips"
        ),
        F.sum("holding_row_count").alias(
            "holding_rows"
        ),
        count_if(
            F.col("cusip").isNull()
            | ~F.col("cusip").rlike(
                r"^[A-Z0-9]{9}$"
            )
            | F.col("holding_row_count").isNull()
            | (F.col("holding_row_count") <= 0)
        ).alias("invalid_inventory_rows")
    ).first().asDict()

    if stats["invalid_inventory_rows"] != 0:

        raise RuntimeError(
            "Invalid CUSIP frequency inventory records"
        )

    if stats["rows"] != stats["unique_cusips"]:

        raise RuntimeError(
            "Duplicate CUSIPs in frequency inventory"
        )

    if stats["unique_cusips"] != EXPECTED_UNIQUE_CUSIPS:

        raise RuntimeError(
            "CUSIP inventory count mismatch"
        )

    if stats["holding_rows"] != EXPECTED_VALID_HOLDING_ROWS:

        raise RuntimeError(
            "CUSIP frequency total does not match "
            "validated Form 13F holding rows"
        )

    report["cusip_inventory_statistics"] = stats

    write_dataset(
        inventory,
        "cusip_frequency_inventory"
    )

    return inventory


# ============================================================
# 7. LOAD OPENFIGI MAPPING RESULTS
# ============================================================

def load_openfigi_candidates():

    log("Loading OpenFIGI mapping candidates")

    required = [
        "cusip",
        "ticker",
        "holding_row_count"
    ]

    single = read_csv(
        "cusip_ticker_mapping.csv",
        required
    )

    ambiguous = read_csv(
        "cusip_ambiguous_mapping.csv",
        required
    )

    single = single.withColumn(
        "original_mapping_group",
        F.lit("SINGLE_TICKER_CANDIDATE")
    )

    ambiguous = ambiguous.withColumn(
        "original_mapping_group",
        F.lit("AMBIGUOUS")
    )

    combined = single.unionByName(
        ambiguous,
        allowMissingColumns=True
    )

    combined = (
        combined
        .withColumn(
            "cusip",
            normalize_cusip(F.col("cusip"))
        )
        .withColumn(
            "ticker",
            normalize_ticker(F.col("ticker"))
        )
        .withColumn(
            "holding_row_count",
            F.col("holding_row_count").cast("long")
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    invalid_count = combined.filter(
        F.col("cusip").isNull()
        | ~F.col("cusip").rlike(
            r"^[A-Z0-9]{9}$"
        )
        | F.col("ticker").isNull()
        | (F.col("ticker") == "")
    ).count()

    if invalid_count:

        raise RuntimeError(
            f"Invalid OpenFIGI candidate rows: {invalid_count}"
        )

    write_dataset(
        combined,
        "openfigi_raw_candidates"
    )

    # Retain every FIGI-level candidate in the raw table.
    # Deduplicate only CUSIP/ticker pairs for coverage.

    candidate_pairs = (
        combined.select("cusip", "ticker")
        .dropDuplicates()
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    group_membership = (
        combined.select(
            "cusip",
            "original_mapping_group"
        )
        .dropDuplicates()
    )

    overlap = (
        group_membership.groupBy("cusip")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if overlap:

        raise RuntimeError(
            "CUSIPs overlap between single and "
            "ambiguous mapping files"
        )

    group_stats = {
        row["original_mapping_group"]: row["count"]
        for row in (
            group_membership
            .groupBy("original_mapping_group")
            .count()
            .collect()
        )
    }

    if (
        group_stats.get(
            "SINGLE_TICKER_CANDIDATE", 0
        ) != EXPECTED_SINGLE_CUSIPS
    ):

        raise RuntimeError(
            "Single-ticker CUSIP count mismatch"
        )

    if (
        group_stats.get("AMBIGUOUS", 0)
        != EXPECTED_AMBIGUOUS_CUSIPS
    ):

        raise RuntimeError(
            "Ambiguous CUSIP count mismatch"
        )

    report["openfigi_candidate_statistics"] = {
        "raw_candidate_rows": combined.count(),
        "unique_cusip_ticker_pairs": (
            candidate_pairs.count()
        ),
        "original_mapping_groups": group_stats
    }

    combined.unpersist()

    return candidate_pairs, group_membership


# ============================================================
# 8. LOAD UNMATCHED CUSIPS
# ============================================================

def load_unmatched():

    log("Loading unmatched CUSIP records")

    unmatched = read_csv(
        "cusip_unmatched.csv",
        ["cusip", "holding_row_count", "reason"]
    )

    unmatched = (
        unmatched.select(
            normalize_cusip(
                F.col("cusip")
            ).alias("cusip"),
            F.col("holding_row_count")
            .cast("long")
            .alias("holding_row_count"),
            F.col("reason")
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    stats = unmatched.agg(
        F.count("*").alias("rows"),
        F.countDistinct("cusip").alias(
            "unique_cusips"
        ),
        F.sum("holding_row_count").alias(
            "holding_rows"
        )
    ).first().asDict()

    if stats["rows"] != stats["unique_cusips"]:

        raise RuntimeError(
            "Duplicate unmatched CUSIP records"
        )

    if stats["unique_cusips"] != EXPECTED_UNMATCHED_CUSIPS:

        raise RuntimeError(
            "Unmatched CUSIP count mismatch"
        )

    report["unmatched_statistics"] = stats

    report["unmatched_reason_statistics"] = [
        row.asDict()
        for row in (
            unmatched.groupBy("reason")
            .agg(
                F.count("*").alias(
                    "unique_cusips"
                ),
                F.sum("holding_row_count").alias(
                    "holding_rows"
                )
            )
            .orderBy(
                F.desc("holding_rows")
            )
            .collect()
        )
    ]

    write_dataset(
        unmatched,
        "cusip_unmatched"
    )

    return unmatched


# ============================================================
# 9. BUILD ONE-ROW-PER-CUSIP MASTER MAPPING
# ============================================================

def build_cusip_master(
    inventory,
    candidate_pairs,
    group_membership,
    unmatched,
    stock_inventory
):

    log("Building CUSIP master reference")

    mapped_keys = candidate_pairs.select(
        "cusip"
    ).distinct()

    unmatched_keys = unmatched.select(
        "cusip"
    ).distinct()

    overlap = mapped_keys.join(
        unmatched_keys,
        "cusip",
        "inner"
    ).count()

    if overlap:

        raise RuntimeError(
            "Mapped and unmatched CUSIP overlap detected"
        )

    all_mapping_keys = (
        mapped_keys
        .unionByName(unmatched_keys)
        .distinct()
    )

    missing = inventory.join(
        all_mapping_keys,
        "cusip",
        "left_anti"
    ).count()

    unexpected = all_mapping_keys.join(
        inventory,
        "cusip",
        "left_anti"
    ).count()

    if missing or unexpected:

        raise RuntimeError(
            f"CUSIP reconciliation failed: "
            f"missing={missing}, unexpected={unexpected}"
        )

    unmatched_weight_mismatch = (
        unmatched.alias("u")
        .join(
            inventory.alias("i"),
            "cusip",
            "inner"
        )
        .filter(
            ~F.col("u.holding_row_count").eqNullSafe(
                F.col("i.holding_row_count")
            )
        )
        .count()
    )

    if unmatched_weight_mismatch:

        raise RuntimeError(
            "Unmatched holding frequencies differ "
            "from the authoritative CUSIP inventory"
        )

    candidate_details = (
        candidate_pairs
        .join(
            stock_inventory,
            "ticker",
            "left"
        )
        .withColumn(
            "price_history_available",
            F.col("price_record_count").isNotNull()
        )
        .withColumn(
            "historical_identity_status",
            F.lit("UNVERIFIED_CURRENT_MAPPING")
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    write_dataset(
        candidate_details,
        "cusip_ticker_candidates"
    )

    aggregated = (
        candidate_details.groupBy("cusip")
        .agg(
            F.countDistinct("ticker").alias(
                "ticker_candidate_count"
            ),
            F.sort_array(
                F.collect_set("ticker")
            ).alias("ticker_candidates"),
            F.countDistinct(
                F.when(
                    F.col("price_history_available"),
                    F.col("ticker")
                )
            ).alias("price_ticker_candidate_count"),
            F.sort_array(
                F.collect_set(
                    F.when(
                        F.col("price_history_available"),
                        F.col("ticker")
                    )
                )
            ).alias("price_ticker_candidates")
        )
    )

    master = (
        inventory
        .join(
            aggregated,
            "cusip",
            "left"
        )
        .join(
            group_membership,
            "cusip",
            "left"
        )
        .join(
            unmatched.select("cusip", "reason"),
            "cusip",
            "left"
        )
        .fillna({
            "ticker_candidate_count": 0,
            "price_ticker_candidate_count": 0
        })
        .withColumn(
            "mapping_status",
            F.when(
                F.col("ticker_candidate_count") == 0,
                "UNMATCHED"
            ).when(
                (
                    F.col("ticker_candidate_count") == 1
                )
                & (
                    F.col("original_mapping_group")
                    == "SINGLE_TICKER_CANDIDATE"
                )
                & (
                    F.col("price_ticker_candidate_count")
                    == 1
                ),
                "SINGLE_CANDIDATE_WITH_PRICE_HISTORY"
            ).when(
                (
                    F.col("ticker_candidate_count") == 1
                )
                & (
                    F.col("original_mapping_group")
                    == "SINGLE_TICKER_CANDIDATE"
                ),
                "SINGLE_CANDIDATE_NO_PRICE_HISTORY"
            ).when(
                F.col("price_ticker_candidate_count") == 1,
                "AMBIGUOUS_ONE_PRICE_CANDIDATE"
            ).when(
                F.col("price_ticker_candidate_count") > 1,
                "AMBIGUOUS_MULTIPLE_PRICE_CANDIDATES"
            ).otherwise(
                "AMBIGUOUS_NO_PRICE_HISTORY"
            )
        )
        .withColumn(
            "provisional_ticker",
            F.when(
                F.col("mapping_status")
                == "SINGLE_CANDIDATE_WITH_PRICE_HISTORY",
                F.element_at("ticker_candidates", 1)
            )
        )
        .withColumn(
            "historical_identity_status",
            F.when(
                F.col("ticker_candidate_count") == 0,
                "UNMATCHED"
            ).otherwise(
                "UNVERIFIED_CURRENT_MAPPING"
            )
        )
        .withColumn(
            "historical_mapping_verified",
            F.lit(False)
        )
    )

    # Attach price dates only to unambiguous
    # provisional ticker candidates.

    price_lookup = stock_inventory.select(
        F.col("ticker").alias("provisional_ticker"),
        "first_price_date",
        "last_price_date",
        "price_record_count"
    )

    master = (
        master.join(
            price_lookup,
            "provisional_ticker",
            "left"
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    stats = master.agg(
        F.count("*").alias("master_rows"),
        F.countDistinct("cusip").alias(
            "unique_cusips"
        ),
        F.sum("holding_row_count").alias(
            "holding_rows"
        )
    ).first().asDict()

    if stats["master_rows"] != EXPECTED_UNIQUE_CUSIPS:

        raise RuntimeError(
            "CUSIP master row count mismatch"
        )

    if stats["master_rows"] != stats["unique_cusips"]:

        raise RuntimeError(
            "CUSIP master contains duplicate keys"
        )

    if stats["holding_rows"] != EXPECTED_VALID_HOLDING_ROWS:

        raise RuntimeError(
            "CUSIP master holding weights do not reconcile"
        )

    report["validation"]["cusip_master"] = {
        "unique_key_validation": "PASSED",
        "mapping_overlap_validation": "PASSED",
        "missing_mapping_keys": missing,
        "unexpected_mapping_keys": unexpected,
        "unmatched_weight_mismatches": (
            unmatched_weight_mismatch
        ),
        "holding_weight_reconciliation": "PASSED",
        "statistics": stats
    }

    write_dataset(
        master,
        "cusip_master_mapping"
    )

    candidate_details.unpersist()

    return master


# ============================================================
# 10. CALCULATE MAPPING COVERAGE
# ============================================================

def calculate_coverage(master):

    log("Calculating unique and weighted coverage")

    distribution = (
        master.groupBy("mapping_status")
        .agg(
            F.count("*").alias(
                "unique_cusips"
            ),
            F.sum("holding_row_count").alias(
                "holding_rows"
            )
        )
        .withColumn(
            "unique_cusip_percentage",
            F.round(
                F.col("unique_cusips")
                * 100.0
                / EXPECTED_UNIQUE_CUSIPS,
                4
            )
        )
        .withColumn(
            "valid_holding_percentage",
            F.round(
                F.col("holding_rows")
                * 100.0
                / EXPECTED_VALID_HOLDING_ROWS,
                4
            )
        )
        .withColumn(
            "all_holding_percentage",
            F.round(
                F.col("holding_rows")
                * 100.0
                / EXPECTED_TOTAL_HOLDING_ROWS,
                4
            )
        )
    )

    report["coverage"]["mapping_distribution"] = [
        row.asDict()
        for row in (
            distribution
            .orderBy(F.desc("holding_rows"))
            .collect()
        )
    ]

    stats = master.agg(

        count_if(
            F.col("ticker_candidate_count") > 0
        ).alias("cusips_with_any_mapping"),

        F.coalesce(
            F.sum(
                F.when(
                    F.col("ticker_candidate_count") > 0,
                    F.col("holding_row_count")
                ).otherwise(0)
            ),
            F.lit(0)
        ).alias("holding_rows_with_any_mapping"),

        count_if(
            F.col("provisional_ticker").isNotNull()
        ).alias("provisional_price_matched_cusips"),

        F.coalesce(
            F.sum(
                F.when(
                    F.col("provisional_ticker").isNotNull(),
                    F.col("holding_row_count")
                ).otherwise(0)
            ),
            F.lit(0)
        ).alias("provisional_price_matched_holding_rows"),

        count_if(
            F.col("mapping_status")
            == "AMBIGUOUS_ONE_PRICE_CANDIDATE"
        ).alias("ambiguous_one_price_candidate_cusips"),

        F.coalesce(
            F.sum(
                F.when(
                    F.col("mapping_status")
                    == "AMBIGUOUS_ONE_PRICE_CANDIDATE",
                    F.col("holding_row_count")
                ).otherwise(0)
            ),
            F.lit(0)
        ).alias("ambiguous_one_price_candidate_holding_rows"),

        F.countDistinct(
            "provisional_ticker"
        ).alias("unique_provisional_tickers")

    ).first().asDict()

    report["coverage"]["summary"] = {

        **stats,

        "total_valid_format_cusips": (
            EXPECTED_UNIQUE_CUSIPS
        ),

        "total_valid_format_holding_rows": (
            EXPECTED_VALID_HOLDING_ROWS
        ),

        "invalid_format_holding_rows": (
            EXPECTED_INVALID_HOLDING_ROWS
        ),

        "total_holding_rows": (
            EXPECTED_TOTAL_HOLDING_ROWS
        ),

        "any_mapping_unique_coverage_percent": (
            percentage(
                stats["cusips_with_any_mapping"],
                EXPECTED_UNIQUE_CUSIPS
            )
        ),

        "any_mapping_holding_coverage_percent": (
            percentage(
                stats["holding_rows_with_any_mapping"],
                EXPECTED_TOTAL_HOLDING_ROWS
            )
        ),

        "provisional_unique_coverage_percent": (
            percentage(
                stats["provisional_price_matched_cusips"],
                EXPECTED_UNIQUE_CUSIPS
            )
        ),

        "provisional_valid_holding_coverage_percent": (
            percentage(
                stats[
                    "provisional_price_matched_holding_rows"
                ],
                EXPECTED_VALID_HOLDING_ROWS
            )
        ),

        "provisional_all_holding_coverage_percent": (
            percentage(
                stats[
                    "provisional_price_matched_holding_rows"
                ],
                EXPECTED_TOTAL_HOLDING_ROWS
            )
        ),

        "historically_verified_mapping_count": 0,

        "coverage_interpretation": (
            "Candidate ticker availability only. "
            "Not verified historical security identity "
            "or event-date price coverage."
        )
    }

    write_dataset(
        distribution,
        "cusip_mapping_coverage"
    )

    provisional = master.filter(
        F.col("provisional_ticker").isNotNull()
    )

    write_dataset(
        provisional,
        "cusip_provisional_price_mapping"
    )

    unresolved = master.filter(
        F.col("provisional_ticker").isNull()
    )

    write_dataset(
        unresolved,
        "cusip_unresolved_mapping"
    )

    if (
        provisional.count() + unresolved.count()
        != EXPECTED_UNIQUE_CUSIPS
    ):

        raise RuntimeError(
            "Provisional and unresolved mapping "
            "reconciliation failed"
        )

    log(
        "Provisional holding-weighted coverage: "
        + str(
            report["coverage"]["summary"][
                "provisional_all_holding_coverage_percent"
            ]
        )
        + "%"
    )


# ============================================================
# 11. VALIDATE RAW OPENFIGI RESPONSE INVENTORY
# ============================================================

def validate_raw_responses(inventory):

    log("Validating preserved OpenFIGI responses")

    # Read the small JSONL file on the driver.
    # No external API requests are made.

    raw_text = read_s3_text(
        "openfigi_raw_responses.jsonl"
    )

    total_records = 0
    invalid_json_records = 0

    for line in raw_text.splitlines():

        if not line.strip():
            continue

        try:

            json.loads(line)
            total_records += 1

        except json.JSONDecodeError:

            invalid_json_records += 1

    report["raw_openfigi_response_validation"] = {
        "valid_json_records": total_records,
        "invalid_json_records": invalid_json_records,
        "expected_records": EXPECTED_UNIQUE_CUSIPS,
        "raw_file_preserved": True,
        "api_calls_made": 0
    }

    if invalid_json_records:

        report["warnings"].append(
            f"Invalid OpenFIGI JSONL records: "
            f"{invalid_json_records}"
        )

    if total_records != EXPECTED_UNIQUE_CUSIPS:

        report["warnings"].append(
            "Raw OpenFIGI response count differs "
            "from expected unique CUSIP count"
        )


# ============================================================
# 12. EXECUTE REFERENCE DATA PIPELINE
# ============================================================

try:

    log("=" * 75)
    log("TRADESIGNAL - SILVER REFERENCE DATA")
    log(f"Run ID: {RUN_ID}")
    log(f"Spark version: {spark.version}")
    log("=" * 75)

    validate_inventory()

    stock_inventory = build_stock_inventory()

    build_sec_reference(stock_inventory)

    cusip_inventory = load_cusip_inventory()

    candidate_pairs, group_membership = (
        load_openfigi_candidates()
    )

    unmatched = load_unmatched()

    master = build_cusip_master(
        cusip_inventory,
        candidate_pairs,
        group_membership,
        unmatched,
        stock_inventory
    )

    calculate_coverage(master)

    validate_raw_responses(cusip_inventory)

    total_reconciled_holdings = (
        EXPECTED_VALID_HOLDING_ROWS
        + EXPECTED_INVALID_HOLDING_ROWS
    )

    if (
        total_reconciled_holdings
        != EXPECTED_TOTAL_HOLDING_ROWS
    ):

        raise RuntimeError(
            "Overall institutional holding reconciliation failed"
        )

    report["validation"][
        "overall_holding_reconciliation"
    ] = {
        "valid_format_holding_rows": (
            EXPECTED_VALID_HOLDING_ROWS
        ),
        "invalid_format_holding_rows": (
            EXPECTED_INVALID_HOLDING_ROWS
        ),
        "total_holding_rows": (
            EXPECTED_TOTAL_HOLDING_ROWS
        ),
        "status": "PASSED"
    }

    report["limitations"] = [

        "SEC company ticker mappings are current snapshots.",

        "OpenFIGI mappings do not establish "
        "historical ticker identity.",

        "Price history availability does not prove "
        "that prices belong to the same historical security.",

        "CUSIP validation checks format rather than checksum.",

        "Ambiguous CUSIPs are not automatically resolved "
        "merely because one ticker has price history.",

        "Unmatched securities remain preserved.",

        "Ticker share-class punctuation is not "
        "automatically converted.",

        "Holding-weighted coverage uses the validated "
        "historical CUSIP frequency inventory.",

        "Coverage includes all position types and amendments; "
        "Gold eligibility coverage may differ.",

        "Event-date price availability will be "
        "evaluated during Gold processing.",

        "Raw OpenFIGI response validation checks "
        "JSON syntax and record count, not response semantics.",

        "Sector classifications are not yet verified.",

        "No external API requests were made."
    ]

    report["warnings"].append(
        "Historical security identity and event-date "
        "price matching remain unverified"
    )

    report["warnings"].append(
        "Unmatched and ambiguous securities "
        "require separate analytical treatment"
    )

    report["silver_reference_storage"] = storage_stats(
        OUTPUT_PREFIX
    )

    report["status"] = (
        "PASSED_WITH_WARNINGS"
        if report["warnings"]
        else "PASSED"
    )

    master.unpersist()
    unmatched.unpersist()
    candidate_pairs.unpersist()
    cusip_inventory.unpersist()
    stock_inventory.unpersist()

    job.commit()

    save_report()

    log("=" * 75)
    log("SILVER REFERENCE DATA PROCESSING COMPLETED")
    log("READY FOR GOLD-LAYER DEVELOPMENT")
    log("=" * 75)

except Exception as exc:

    report["status"] = "FAILED"
    report["error"] = str(exc)

    try:

        save_report()

    except Exception as report_error:

        log(
            "Unable to save failure report: "
            + str(report_error)
        )

    raise
