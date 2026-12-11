
import sys
import json
import time
import re
import boto3

from datetime import datetime, timezone
from functools import reduce

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from pyspark import StorageLevel

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions


# ============================================================
# 1. INITIALIZATION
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
spark.conf.set("spark.sql.shuffle.partitions", "128")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
spark.conf.set("spark.sql.csv.parser.columnPruning.enabled", "false")
spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
# Parquet calendar compatibility
spark.conf.set("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED")
spark.conf.set("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
spark.conf.set("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
spark.conf.set("spark.sql.parquet.int96RebaseModeInRead", "CORRECTED")

BUCKET = "tradesignal-data-lake-2026"
ROOT = f"s3://{BUCKET}"

SOURCE_PREFIX = "temp/sec_insider_345/"
SOURCE = f"{ROOT}/{SOURCE_PREFIX}"

SILVER = f"{ROOT}/silver/sec_insider_345/"
ENRICHED = f"{ROOT}/silver/insider_transactions/"

RUN_ID = datetime.now(timezone.utc).strftime(
    "%Y%m%dT%H%M%S%fZ"
)

QUARANTINE = (
    f"{ROOT}/quarantine/sec_insider_345/{RUN_ID}/"
)

REPORT_KEY = (
    f"reports/silver/sec_insider_345/"
    f"{RUN_ID}/validation_summary.json"
)

START = time.time()
s3 = boto3.client("s3")

TABLES = {
    "SUBMISSION": 14,
    "REPORTINGOWNER": 13,
    "NONDERIV_TRANS": 28,
    "NONDERIV_HOLDING": 14,
    "DERIV_TRANS": 42,
    "DERIV_HOLDING": 26,
    "FOOTNOTES": 3,
    "OWNER_SIGNATURE": 3
}

DATE_COLUMNS = {
    "FILING_DATE",
    "PERIOD_OF_REPORT",
    "DATE_OF_ORIG_SUB",
    "TRANS_DATE",
    "DEEMED_EXECUTION_DATE",
    "EXERCISE_DATE",
    "EXCERCISE_DATE",
    "EXPIRATION_DATE",
    "OWNERSIGNATUREDATE"
}

NUMERIC_COLUMNS = {
    "CONV_EXERCISE_PRICE",
    "UNDLYNG_SEC_SHARES",
    "UNDLYNG_SEC_VALUE",
    "SHRS_OWND_FOLWNG_TRANS",
    "VALU_OWND_FOLWNG_TRANS",
    "TRANS_SHARES",
    "TRANS_TOTAL_VALUE",
    "TRANS_PRICEPERSHARE"
}

BOOLEAN_COLUMNS = {
    "NO_SECURITIES_OWNED",
    "NOT_SUBJECT_SEC16",
    "FORM3_HOLDINGS_REPORTED",
    "FORM4_TRANS_REPORTED",
    "AFF10B5ONE",
    "EQUITY_SWAP_INVOLVED"
}

report = {
    "run_id": RUN_ID,
    "job_name": args["JOB_NAME"],
    "status": "RUNNING",
    "spark_version": spark.version,
    "source_path": SOURCE,
    "silver_path": SILVER,
    "enriched_path": ENRICHED,
    "quarantine_path": QUARANTINE,
    "tables": {},
    "warnings": []
}

print("=" * 80, flush=True)
print("TRADESIGNAL - SILVER SEC INSIDER TRANSACTIONS", flush=True)
print("Run ID:", RUN_ID, flush=True)
print("Spark version:", spark.version, flush=True)
print("=" * 80, flush=True)


# ============================================================
# 2. HELPER FUNCTIONS
# ============================================================

def list_objects(prefix):

    paginator = s3.get_paginator("list_objects_v2")
    objects = []

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix
    ):
        objects.extend(page.get("Contents", []))

    return objects


def storage_statistics(prefix):

    objects = [
        obj for obj in list_objects(prefix)
        if obj["Key"].endswith(".parquet")
    ]

    total_bytes = sum(obj["Size"] for obj in objects)

    return {
        "parquet_files": len(objects),
        "bytes": total_bytes,
        "gib": round(total_bytes / (1024 ** 3), 4)
    }


def save_report():

    report["execution_minutes"] = round(
        (time.time() - START) / 60, 2
    )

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

    print(
        f"Report: {ROOT}/{REPORT_KEY}",
        flush=True
    )


def parse_date(column_name):

    value = F.trim(F.col(column_name))

    return F.coalesce(
        F.to_date(
            F.try_to_timestamp(
                F.initcap(F.lower(value)),
                F.lit("dd-MMM-yyyy")
            )
        ),
        F.to_date(
            F.try_to_timestamp(
                value,
                F.lit("yyyy-MM-dd")
            )
        ),
        F.to_date(
            F.try_to_timestamp(
                value,
                F.lit("MM/dd/yyyy")
            )
        )
    )


def parse_boolean(column_name):

    value = F.upper(F.trim(F.col(column_name)))

    return (
        F.when(
            value.isin("1", "TRUE", "Y", "YES"),
            F.lit(True)
        )
        .when(
            value.isin("0", "FALSE", "N", "NO"),
            F.lit(False)
        )
        .otherwise(F.lit(None).cast("boolean"))
    )


def write_parquet(df, path, partitions=64):

    (
        df.repartition(
            partitions,
            F.col("source_year")
        )
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("source_year")
        .parquet(path)
    )


# ============================================================
# 3. SOURCE INVENTORY VALIDATION
# ============================================================

try:

    objects = [
        obj for obj in list_objects(SOURCE_PREFIX)
        if obj["Key"].lower().endswith(".tsv")
    ]

    expected_quarters = {
        f"{year}q{quarter}"
        for year in range(2006, 2027)
        for quarter in range(1, 5)
        if year < 2026 or quarter <= 3
    }

    inventory = {
        table: [] for table in TABLES
    }

    source_quarters = set()
    inventory_pairs = set()

    for obj in objects:

        key = obj["Key"]
        relative = key[len(SOURCE_PREFIX):]
        parts = relative.split("/")

        if len(parts) != 2:
            raise RuntimeError(
                f"Unexpected source path: {key}"
            )

        quarter = parts[0]

        table = parts[1].rsplit(".", 1)[0].upper()

        if table not in TABLES:
            raise RuntimeError(
                f"Unexpected table: {table}"
            )

        pair = (quarter, table)

        if pair in inventory_pairs:
            raise RuntimeError(
                f"Duplicate source file: {pair}"
            )

        inventory_pairs.add(pair)
        source_quarters.add(quarter)

        inventory[table].append({
            "path": f"{ROOT}/{key}",
            "quarter": quarter,
            "bytes": obj["Size"]
        })

    expected_pairs = {
        (quarter, table)
        for quarter in expected_quarters
        for table in TABLES
    }

    if inventory_pairs != expected_pairs:

        missing = sorted(
            expected_pairs - inventory_pairs
        )

        unexpected = sorted(
            inventory_pairs - expected_pairs
        )

        raise RuntimeError(
            f"Inventory mismatch. "
            f"Missing: {missing}. "
            f"Unexpected: {unexpected}"
        )

    source_bytes = sum(
        obj["Size"] for obj in objects
    )

    report["source_inventory"] = {
        "expected_archives": 83,
        "validated_archives": len(source_quarters),
        "expected_tsv_files": 664,
        "validated_tsv_files": len(objects),
        "source_bytes": source_bytes,
        "source_gib": round(
            source_bytes / (1024 ** 3), 4
        ),
        "status": "PASSED"
    }

    print("Source archives:", len(source_quarters), flush=True)
    print("Source TSV files:", len(objects), flush=True)
    print("Source inventory validation PASSED", flush=True)


    # ========================================================
    # 4. READ TSV WITH SCHEMA EVOLUTION
    # ========================================================

    def read_tsv_group(paths):

        # FAILFAST prevents silently accepting malformed CSV
        # records that Spark identifies as parsing errors.

        return (
            spark.read
            .option("header", "true")
            .option("sep", "\t")
            .option("encoding", "UTF-8")
            .option("inferSchema", "false")
            .option("mode", "FAILFAST")
            .option("enforceSchema", "false")
            .option("multiLine", "false")
            .option("quote", '"')
            .option("escape", '"')
            .option("maxColumns", "100")
            .csv(paths)
            .withColumn(
                "source_file",
                F.input_file_name()
            )
        )


    def read_table(table):

        entries = inventory[table]

        if table == "SUBMISSION":

            old_paths = [
                entry["path"]
                for entry in entries
                if int(entry["quarter"][:4]) < 2023
            ]

            new_paths = [
                entry["path"]
                for entry in entries
                if int(entry["quarter"][:4]) >= 2023
            ]

            if len(old_paths) != 68:
                raise RuntimeError(
                    "Expected 68 older submission files"
                )

            if len(new_paths) != 15:
                raise RuntimeError(
                    "Expected 15 newer submission files"
                )

            old_df = read_tsv_group(old_paths)
            new_df = read_tsv_group(new_paths)

            if len(old_df.columns) - 1 != 13:
                raise RuntimeError(
                    "Unexpected historical submission schema"
                )

            if len(new_df.columns) - 1 != 14:
                raise RuntimeError(
                    "Unexpected recent submission schema"
                )

            if "AFF10B5ONE" not in new_df.columns:
                raise RuntimeError(
                    "Missing AFF10B5ONE column"
                )

            df = old_df.unionByName(
                new_df,
                allowMissingColumns=True
            )

        else:

            df = read_tsv_group([
                entry["path"]
                for entry in entries
            ])

        actual_columns = len(df.columns) - 1

        if actual_columns != TABLES[table]:

            raise RuntimeError(
                f"{table}: expected {TABLES[table]} "
                f"columns, found {actual_columns}"
            )

        df = (
            df.withColumn(
                "source_quarter",
                F.regexp_extract(
                    F.col("source_file"),
                    r"/sec_insider_345/(\d{4}q[1-4])/",
                    1
                )
            )
            .withColumn(
                "source_year",
                F.substring(
                    F.col("source_quarter"),
                    1,
                    4
                ).cast("int")
            )
        )

        return df


    # ========================================================
    # 5. CLEAN AND STANDARDIZE TABLES
    # ========================================================

    def standardize_table(df):

        original_columns = [
            column for column in df.columns
            if column not in {
                "source_file",
                "source_quarter",
                "source_year"
            }
        ]

        # Preserve raw text for fields being converted.
        # Identifiers are never converted to integers.

        for column in original_columns:

            if column in DATE_COLUMNS:

                df = (
                    df.withColumn(
                        column + "_RAW",
                        F.col(column)
                    )
                    .withColumn(
                        column,
                        parse_date(column)
                    )
                )

            elif column in NUMERIC_COLUMNS:

                df = (
                    df.withColumn(
                        column + "_RAW",
                        F.col(column)
                    )
                    .withColumn(
                        column,
                        F.trim(
                            F.col(column)
                        ).cast(
                            DecimalType(28, 10)
                        )
                    )
                )

            elif column in BOOLEAN_COLUMNS:

                df = (
                    df.withColumn(
                        column + "_RAW",
                        F.col(column)
                    )
                    .withColumn(
                        column,
                        parse_boolean(column)
                    )
                )

        df = df.withColumn(
            "ACCESSION_NUMBER",
            F.trim(F.col("ACCESSION_NUMBER"))
        )

        for column in ["ISSUERCIK", "RPTOWNERCIK"]:

            if column in df.columns:

                df = df.withColumn(
                    column,
                    F.when(
                        F.trim(F.col(column)).rlike(
                            r"^\d{1,10}$"
                        ),
                        F.lpad(
                            F.trim(F.col(column)),
                            10,
                            "0"
                        )
                    ).otherwise(F.col(column))
                )

        if "ISSUERTRADINGSYMBOL" in df.columns:

            df = df.withColumn(
                "issuer_ticker_normalized",
                F.upper(
                    F.trim(
                        F.col("ISSUERTRADINGSYMBOL")
                    )
                )
            )

        if "DOCUMENT_TYPE" in df.columns:

            df = (
                df.withColumn(
                    "DOCUMENT_TYPE",
                    F.upper(
                        F.trim(F.col("DOCUMENT_TYPE"))
                    )
                )
                .withColumn(
                    "is_amendment",
                    F.col("DOCUMENT_TYPE").endswith("/A")
                )
            )

        if "TRANS_CODE" in df.columns:

            df = df.withColumn(
                "TRANS_CODE",
                F.upper(
                    F.trim(F.col("TRANS_CODE"))
                )
            )

        return df


    def quality_expression(df):

        quality = (
            F.when(
                F.col("ACCESSION_NUMBER").isNull() |
                ~F.col("ACCESSION_NUMBER").rlike(
                    r"^\d{10}-\d{2}-\d{6}$"
                ),
                F.lit("INVALID_ACCESSION")
            )
            .when(
                F.col("source_year").isNull(),
                F.lit("INVALID_SOURCE_YEAR")
            )
        )

        return quality.otherwise(F.lit("VALID"))


    # ========================================================
    # 6. PROCESS ALL EIGHT TABLES
    # ========================================================

    total_source_rows = 0
    total_silver_rows = 0
    total_quarantined_rows = 0

    for table in TABLES:

        table_start = time.time()

        print("\n" + "=" * 80, flush=True)
        print("PROCESSING TABLE:", table, flush=True)
        print("=" * 80, flush=True)

        raw = read_table(table)

        df = standardize_table(raw)

        df = (
            df.withColumn(
                "quality_status",
                quality_expression(df)
            )
            .persist(StorageLevel.DISK_ONLY)
        )

        # Collect row counts and conversion warnings.

        expressions = [
            F.count("*").alias("source_rows"),
            F.sum(
                F.when(
                    F.col("quality_status") == "VALID",
                    1
                ).otherwise(0)
            ).alias("valid_rows")
        ]

        conversion_columns = [
            column for column in df.columns
            if column.endswith("_RAW")
        ]

        for raw_column in conversion_columns:

            typed_column = raw_column[:-4]

            expressions.append(
                F.sum(
                    F.when(
                        F.col(raw_column).isNotNull() &
                        (
                            F.length(
                                F.trim(F.col(raw_column))
                            ) > 0
                        ) &
                        F.col(typed_column).isNull(),
                        1
                    ).otherwise(0)
                ).alias(
                    typed_column + "_conversion_failures"
                )
            )

        statistics = (
            df.agg(*expressions)
            .first()
            .asDict()
        )

        source_rows = int(
            statistics["source_rows"]
        )

        valid_rows = int(
            statistics["valid_rows"] or 0
        )

        invalid_rows = source_rows - valid_rows

        conversion_failures = {
            key: int(value or 0)
            for key, value in statistics.items()
            if key.endswith("_conversion_failures")
        }

        if any(conversion_failures.values()):

            report["warnings"].append(
                f"{table}: field conversion failures "
                f"retained with original raw values"
            )

        print("Source rows:", source_rows, flush=True)
        print("Valid rows:", valid_rows, flush=True)
        print("Invalid rows:", invalid_rows, flush=True)
        print(
            "Conversion failures:",
            conversion_failures,
            flush=True
        )

        if invalid_rows > 0:

            invalid = df.filter(
                F.col("quality_status") != "VALID"
            )

            (
                invalid.write
                .mode("overwrite")
                .parquet(
                    QUARANTINE +
                    table.lower() +
                    "/invalid_records/"
                )
            )

            report["warnings"].append(
                f"{table}: {invalid_rows} "
                f"invalid-key records quarantined"
            )

        clean = (
            df.filter(
                F.col("quality_status") == "VALID"
            )
            .drop("quality_status")
        )

        # Preserve source records, including amendments.
        # No blanket transaction deduplication is performed.

        output_path = SILVER + table.lower() + "/"

        write_parquet(
            clean,
            output_path,
            partitions=64
        )

        output_df = spark.read.parquet(output_path)
        output_rows = output_df.count()

        if output_rows != valid_rows:

            raise RuntimeError(
                f"{table}: output reconciliation failed. "
                f"Expected {valid_rows}, got {output_rows}"
            )

        if source_rows != output_rows + invalid_rows:

            raise RuntimeError(
                f"{table}: source reconciliation failed"
            )

        storage = storage_statistics(
            f"silver/sec_insider_345/{table.lower()}/"
        )

        table_report = {
            "source_files": len(inventory[table]),
            "source_bytes": sum(
                entry["bytes"]
                for entry in inventory[table]
            ),
            "source_rows": source_rows,
            "quarantined_rows": invalid_rows,
            "silver_output_rows": output_rows,
            "conversion_failures": conversion_failures,
            "row_reconciliation": "PASSED",
            "storage": storage,
            "execution_minutes": round(
                (time.time() - table_start) / 60,
                2
            )
        }

        report["tables"][table] = table_report

        total_source_rows += source_rows
        total_silver_rows += output_rows
        total_quarantined_rows += invalid_rows

        df.unpersist()

        print(
            json.dumps(
                table_report,
                indent=2
            ),
            flush=True
        )

        save_report()

        print(
            f"{table} COMPLETED SUCCESSFULLY",
            flush=True
        )


    # ========================================================
    # 7. LOAD STANDARDIZED ANALYTICAL TABLES
    # ========================================================

    print("\nCREATING ENRICHED TRANSACTIONS", flush=True)

    submission = spark.read.parquet(
        SILVER + "submission/"
    )

    owners = spark.read.parquet(
        SILVER + "reportingowner/"
    )

    nonderiv = spark.read.parquet(
        SILVER + "nonderiv_trans/"
    )

    deriv = spark.read.parquet(
        SILVER + "deriv_trans/"
    )


    # ========================================================
    # 8. CREATE UNIQUE FILING DIMENSION
    # ========================================================

    # Keep filing metadata separate from transactions.
    # Do not arbitrarily select between conflicting filings.

    filing_columns = [
        "ACCESSION_NUMBER",
        "FILING_DATE",
        "PERIOD_OF_REPORT",
        "DATE_OF_ORIG_SUB",
        "DOCUMENT_TYPE",
        "ISSUERCIK",
        "ISSUERNAME",
        "ISSUERTRADINGSYMBOL",
        "issuer_ticker_normalized",
        "AFF10B5ONE",
        "is_amendment"
    ]

    filing_variants = (
        submission.select(*filing_columns)
        .dropDuplicates()
    )

    filing_key_counts = (
        filing_variants
        .groupBy("ACCESSION_NUMBER")
        .count()
    )

    conflicting_filing_keys = (
        filing_key_counts
        .filter(F.col("count") > 1)
        .select("ACCESSION_NUMBER")
        .persist(StorageLevel.DISK_ONLY)
    )

    conflicting_filing_count = (
        conflicting_filing_keys.count()
    )

    if conflicting_filing_count > 0:

        (
            filing_variants.join(
                conflicting_filing_keys,
                "ACCESSION_NUMBER",
                "inner"
            )
            .write
            .mode("overwrite")
            .parquet(
                QUARANTINE +
                "conflicting_filing_metadata/"
            )
        )

        report["warnings"].append(
            f"{conflicting_filing_count} accession numbers "
            f"have conflicting filing metadata"
        )

    filing_dimension = (
        filing_variants.join(
            conflicting_filing_keys,
            "ACCESSION_NUMBER",
            "left_anti"
        )
        .withColumn(
            "filing_metadata_found",
            F.lit(True)
        )
    )


    # ========================================================
    # 9. AGGREGATE REPORTING OWNERS
    # ========================================================

    # One row per accession number.
    # Prevents many-to-many transaction multiplication.

    owner_dimension = (
        owners.groupBy("ACCESSION_NUMBER")
        .agg(
            F.countDistinct(
                "RPTOWNERCIK"
            ).alias("reporting_owner_count"),

            F.sort_array(
                F.collect_set("RPTOWNERCIK")
            ).alias("reporting_owner_ciks"),

            F.sort_array(
                F.collect_set("RPTOWNERNAME")
            ).alias("reporting_owner_names"),

            F.sort_array(
                F.collect_set(
                    "RPTOWNER_RELATIONSHIP"
                )
            ).alias("reporting_owner_relationships"),

            F.sort_array(
                F.collect_set("RPTOWNER_TITLE")
            ).alias("reporting_owner_titles"),

            F.max(
                F.when(
                    F.lower(
                        F.col("RPTOWNER_RELATIONSHIP")
                    ).contains("director"),
                    1
                ).otherwise(0)
            ).cast("boolean").alias("has_director"),

            F.max(
                F.when(
                    F.lower(
                        F.col("RPTOWNER_RELATIONSHIP")
                    ).contains("officer"),
                    1
                ).otherwise(0)
            ).cast("boolean").alias("has_officer"),

            F.max(
                F.when(
                    F.lower(
                        F.col("RPTOWNER_RELATIONSHIP")
                    ).contains("tenpercentowner"),
                    1
                ).otherwise(0)
            ).cast("boolean").alias("has_ten_percent_owner")
        )
    )


    # ========================================================
    # 10. STANDARDIZE TRANSACTION DATASET
    # ========================================================

    common_columns = [
        "ACCESSION_NUMBER",
        "transaction_id",
        "transaction_category",
        "SECURITY_TITLE",
        "TRANS_DATE",
        "DEEMED_EXECUTION_DATE",
        "TRANS_FORM_TYPE",
        "TRANS_CODE",
        "TRANS_SHARES",
        "TRANS_PRICEPERSHARE",
        "TRANS_ACQUIRED_DISP_CD",
        "SHRS_OWND_FOLWNG_TRANS",
        "DIRECT_INDIRECT_OWNERSHIP",
        "NATURE_OF_OWNERSHIP",
        "EQUITY_SWAP_INVOLVED",
        "source_file",
        "source_quarter",
        "source_year"
    ]

    nonderiv_standard = (
        nonderiv.withColumn(
            "transaction_id",
            F.col("NONDERIV_TRANS_SK")
        )
        .withColumn(
            "transaction_category",
            F.lit("NON_DERIVATIVE")
        )
        .select(*common_columns)
    )

    deriv_standard = (
        deriv.withColumn(
            "transaction_id",
            F.col("DERIV_TRANS_SK")
        )
        .withColumn(
            "transaction_category",
            F.lit("DERIVATIVE")
        )
        .select(*common_columns)
    )

    transactions = nonderiv_standard.unionByName(
        deriv_standard
    )

    expected_transactions = (
        report["tables"]["NONDERIV_TRANS"][
            "silver_output_rows"
        ] +
        report["tables"]["DERIV_TRANS"][
            "silver_output_rows"
        ]
    )

    enriched = (
        transactions
        .join(
            filing_dimension,
            "ACCESSION_NUMBER",
            "left"
        )
        .join(
            owner_dimension,
            "ACCESSION_NUMBER",
            "left"
        )
        .join(
            conflicting_filing_keys.withColumn(
                "filing_metadata_conflict",
                F.lit(True)
            ),
            "ACCESSION_NUMBER",
            "left"
        )
    )

    enriched = (
        enriched.withColumn(
            "filing_metadata_found",
            F.coalesce(
                F.col("filing_metadata_found"),
                F.lit(False)
            )
        )
        .withColumn(
            "filing_metadata_conflict",
            F.coalesce(
                F.col("filing_metadata_conflict"),
                F.lit(False)
            )
        )
        .withColumn(
            "filing_year",
            F.year("FILING_DATE")
        )
        .withColumn(
            "filing_delay_days",
            F.datediff(
                F.col("FILING_DATE"),
                F.col("TRANS_DATE")
            )
        )
        .withColumn(
            "transaction_value",
            (
                F.col("TRANS_SHARES") *
                F.col("TRANS_PRICEPERSHARE")
            ).cast(DecimalType(38, 10))
        )
        .withColumn(
            "transaction_direction",
            F.when(
                F.col("TRANS_CODE") == "P",
                "PURCHASE"
            )
            .when(
                F.col("TRANS_CODE") == "S",
                "SALE"
            )
            .otherwise("OTHER")
        )
        .withColumn(
            "is_purchase_sale_candidate",
            F.coalesce(
                (
                    F.col("transaction_category") ==
                    "NON_DERIVATIVE"
                ) &
                (
                    (
                        (F.col("TRANS_CODE") == "P") &
                        (F.col("TRANS_ACQUIRED_DISP_CD") == "A")
                    ) |
                    (
                        (F.col("TRANS_CODE") == "S") &
                        (F.col("TRANS_ACQUIRED_DISP_CD") == "D")
                    )
                ),
                F.lit(False)
            )
        )
        .withColumn(
            "is_analytics_candidate",
            F.coalesce(
                F.col("is_purchase_sale_candidate") &
                F.col("filing_metadata_found") &
                F.col("FILING_DATE").isNotNull() &
                F.col("TRANS_DATE").isNotNull() &
                (
                    F.length(
                        F.trim(
                            F.col("issuer_ticker_normalized")
                        )
                    ) > 0
                ) &
                (F.col("TRANS_SHARES") > 0) &
                (F.col("TRANS_PRICEPERSHARE") > 0) &
                (F.col("filing_delay_days") >= 0),
                F.lit(False)
            )
        )
        .persist(StorageLevel.DISK_ONLY)
    )


    # ========================================================
    # 11. ENRICHED TRANSACTION VALIDATION
    # ========================================================

    enriched_statistics = (
        enriched.agg(

            F.count("*").alias("total_transactions"),

            F.countDistinct(
                "ACCESSION_NUMBER"
            ).alias("unique_transaction_filings"),

            F.countDistinct(
                "ISSUERCIK"
            ).alias("unique_issuer_ciks"),

            F.countDistinct(
                "issuer_ticker_normalized"
            ).alias("unique_issuer_tickers"),

            F.sum(
                F.when(
                    ~F.col("filing_metadata_found"),
                    1
                ).otherwise(0)
            ).alias("missing_filing_metadata"),

            F.sum(
                F.when(
                    F.col("filing_metadata_conflict"),
                    1
                ).otherwise(0)
            ).alias("conflicting_filing_transactions"),

            F.sum(
                F.when(
                    F.col("reporting_owner_count").isNull(),
                    1
                ).otherwise(0)
            ).alias("missing_reporting_owners"),

            F.sum(
                F.when(
                    F.col("reporting_owner_count") > 1,
                    1
                ).otherwise(0)
            ).alias("multi_owner_transactions"),

            F.sum(
                F.when(
                    F.col("is_purchase_sale_candidate"),
                    1
                ).otherwise(0)
            ).alias("purchase_sale_candidates"),

            F.sum(
                F.when(
                    F.col("is_analytics_candidate"),
                    1
                ).otherwise(0)
            ).alias("analytics_candidates"),

            F.sum(
                F.when(
                    F.col("is_amendment") == True,
                    1
                ).otherwise(0)
            ).alias("amended_filing_transactions"),

            F.sum(
                F.when(
                    F.col("filing_delay_days") < 0,
                    1
                ).otherwise(0)
            ).alias("negative_filing_delay"),

            F.min(
                "FILING_DATE"
            ).alias("earliest_filing_date"),

            F.max(
                "FILING_DATE"
            ).alias("latest_filing_date"),

            F.min(
                "TRANS_DATE"
            ).alias("earliest_transaction_date"),

            F.max(
                "TRANS_DATE"
            ).alias("latest_transaction_date")

        )
        .first()
        .asDict()
    )

    actual_transactions = (
        enriched_statistics["total_transactions"]
    )

    if actual_transactions != expected_transactions:

        raise RuntimeError(
            "Transaction join reconciliation failed. "
            f"Expected {expected_transactions}, "
            f"actual {actual_transactions}"
        )

    print(
        "Transaction join reconciliation PASSED",
        flush=True
    )

    print(
        "Expected transactions:",
        expected_transactions,
        flush=True
    )

    print(
        "Enriched transactions:",
        actual_transactions,
        flush=True
    )

    print(
        "No transaction multiplication detected",
        flush=True
    )


    # ========================================================
    # 12. TRANSACTION CLASSIFICATION STATISTICS
    # ========================================================

    transaction_code_statistics = [
        row.asDict()
        for row in (
            enriched.groupBy(
                "transaction_category",
                "TRANS_CODE"
            )
            .count()
            .orderBy(
                "transaction_category",
                F.desc("count")
            )
            .collect()
        )
    ]

    form_statistics = [
        row.asDict()
        for row in (
            submission.groupBy("DOCUMENT_TYPE")
            .count()
            .orderBy("DOCUMENT_TYPE")
            .collect()
        )
    ]

    yearly_statistics = [
        row.asDict()
        for row in (
            enriched.groupBy("source_year")
            .agg(
                F.count("*").alias("transactions"),

                F.sum(
                    F.when(
                        F.col("is_purchase_sale_candidate"),
                        1
                    ).otherwise(0)
                ).alias("purchase_sale_candidates"),

                F.sum(
                    F.when(
                        F.col("is_analytics_candidate"),
                        1
                    ).otherwise(0)
                ).alias("analytics_candidates")
            )
            .orderBy("source_year")
            .collect()
        )
    ]


    # ========================================================
    # 13. WRITE ENRICHED PARQUET DATASET
    # ========================================================

    print(
        "Writing enriched transaction dataset",
        flush=True
    )

    write_parquet(
        enriched,
        ENRICHED,
        partitions=128
    )

    enriched_output_rows = (
        spark.read.parquet(ENRICHED).count()
    )

    if enriched_output_rows != expected_transactions:

        raise RuntimeError(
            "Enriched output reconciliation failed"
        )

    enriched_storage = storage_statistics(
        "silver/insider_transactions/"
    )

    enriched.unpersist()
    conflicting_filing_keys.unpersist()


    # ========================================================
    # 14. FINAL VALIDATION REPORT
    # ========================================================

    if total_source_rows != (
        total_silver_rows + total_quarantined_rows
    ):

        raise RuntimeError(
            "Final source reconciliation failed"
        )

    silver_bytes = sum(
        item["storage"]["bytes"]
        for item in report["tables"].values()
    )

    silver_files = sum(
        item["storage"]["parquet_files"]
        for item in report["tables"].values()
    )

    report["overall_reconciliation"] = {
        "source_rows": total_source_rows,
        "silver_table_rows": total_silver_rows,
        "quarantined_rows": total_quarantined_rows,
        "status": "PASSED"
    }

    report["schema_evolution"] = {
        "table": "SUBMISSION",
        "historical_schema_columns": 13,
        "recent_schema_columns": 14,
        "historical_archives": 68,
        "recent_archives": 15,
        "new_column": "AFF10B5ONE",
        "historical_missing_values": "NULL",
        "alignment_method": "unionByName"
    }

    report["enriched_transactions"] = {
        "expected_transactions": expected_transactions,
        "output_transactions": enriched_output_rows,
        "join_reconciliation": "PASSED",
        "conflicting_filing_keys": conflicting_filing_count,
        "statistics": enriched_statistics,
        "storage": enriched_storage
    }

    report["transaction_code_statistics"] = (
        transaction_code_statistics
    )

    report["form_statistics"] = form_statistics

    report["yearly_statistics"] = yearly_statistics

    report["silver_storage"] = {
        "parquet_files": silver_files,
        "bytes": silver_bytes,
        "gib": round(
            silver_bytes / (1024 ** 3), 4
        ),
        "raw_to_curated_size_ratio": round(
            source_bytes / silver_bytes,
            4
        ) if silver_bytes else None,
        "compression": "snappy",
        "partition_column": "source_year"
    }

    report["limitations"] = [
        "Filing acceptance timestamps are not available "
        "in the supplied submission schema.",

        "Historical ticker identity has not been "
        "validated against market prices.",

        "Original and amended filings are preserved. "
        "Amendment reconciliation remains a Gold-layer task.",

        "Purchase and sale codes may represent "
        "open-market or private transactions.",

        "Transaction value is calculated from reported "
        "shares and price, not verified cash proceeds.",

        "Source record counts are based on parsed TSV "
        "records, not an independent physical row count.",

        "Analytics candidates are preliminary and "
        "not finalized investment signals."
    ]

    if enriched_statistics["missing_filing_metadata"]:

        report["warnings"].append(
            "Some transactions lack unambiguous "
            "filing metadata"
        )

    if enriched_statistics["missing_reporting_owners"]:

        report["warnings"].append(
            "Some transactions lack reporting owner metadata"
        )

    if enriched_statistics["negative_filing_delay"]:

        report["warnings"].append(
            "Some transaction dates occur after filing dates"
        )

    report["status"] = (
        "PASSED_WITH_WARNINGS"
        if report["warnings"]
        else "PASSED"
    )

    save_report()

    print("\n" + "=" * 80, flush=True)
    print("FINAL VALIDATION SUMMARY", flush=True)
    print("=" * 80, flush=True)

    print(
        json.dumps(
            report,
            indent=2,
            default=str
        ),
        flush=True
    )

    job.commit()

    print(
        "SEC INSIDER SILVER PROCESSING COMPLETED",
        flush=True
    )

except Exception as error:

    report["status"] = "FAILED"
    report["error"] = str(error)

    print(
        "PROCESSING FAILED:",
        str(error),
        flush=True
    )

    try:
        save_report()
    except Exception as report_error:
        print(
            "Unable to save failure report:",
            str(report_error),
            flush=True
        )

    raise
