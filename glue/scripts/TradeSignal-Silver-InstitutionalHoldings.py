
import sys
import json
import time
import boto3

from datetime import datetime, timezone
from collections import defaultdict

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.storagelevel import StorageLevel

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions


# ============================================================
# 1. JOB INITIALIZATION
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

# Prevent the ancient datetime error encountered previously.
spark.conf.set(
    "spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED"
)
spark.conf.set(
    "spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED"
)
spark.conf.set(
    "spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED"
)
spark.conf.set(
    "spark.sql.parquet.int96RebaseModeInRead", "CORRECTED"
)

spark.conf.set(
    "spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024)
)

START = time.time()

RUN_ID = datetime.now(timezone.utc).strftime(
    "%Y%m%dT%H%M%S%fZ"
)

BUCKET = "tradesignal-data-lake-2026"

SOURCE_PREFIX = "temp/sec_13f/"
SILVER_PREFIX = "silver/sec_13f/"
ENRICHED_PREFIX = "silver/institutional_holdings/"

QUARANTINE_PREFIX = (
    f"quarantine/sec_13f/{RUN_ID}/"
)

REPORT_PREFIX = (
    f"reports/silver/sec_13f/{RUN_ID}/"
)

EXPECTED_ARCHIVES = 54
EXPECTED_FILES = 378
EXPECTED_HOLDINGS = 124012468

s3 = boto3.client("s3", region_name="us-east-2")

report = {
    "run_id": RUN_ID,
    "job_name": args["JOB_NAME"],
    "spark_version": spark.version,
    "status": "RUNNING",
    "tables": {},
    "warnings": [],
    "source_inventory": {},
    "enriched_holdings": {}
}


# ============================================================
# 2. EXACT SOURCE SCHEMAS
# ============================================================

SCHEMAS = {
    "SUBMISSION": """
        ACCESSION_NUMBER FILING_DATE SUBMISSIONTYPE
        CIK PERIODOFREPORT
    """,

    "COVERPAGE": """
        ACCESSION_NUMBER REPORTCALENDARORQUARTER
        ISAMENDMENT AMENDMENTNO AMENDMENTTYPE
        CONFDENIEDEXPIRED DATEDENIEDEXPIRED
        DATEREPORTED REASONFORNONCONFIDENTIALITY
        FILINGMANAGER_NAME FILINGMANAGER_STREET1
        FILINGMANAGER_STREET2 FILINGMANAGER_CITY
        FILINGMANAGER_STATEORCOUNTRY
        FILINGMANAGER_ZIPCODE REPORTTYPE
        FORM13FFILENUMBER CRDNUMBER SECFILENUMBER
        PROVIDEINFOFORINSTRUCTION5 ADDITIONALINFORMATION
    """,

    "SUMMARYPAGE": """
        ACCESSION_NUMBER OTHERINCLUDEDMANAGERSCOUNT
        TABLEENTRYTOTAL TABLEVALUETOTAL
        ISCONFIDENTIALOMITTED
    """,

    "OTHERMANAGER": """
        ACCESSION_NUMBER OTHERMANAGER_SK CIK
        FORM13FFILENUMBER CRDNUMBER SECFILENUMBER NAME
    """,

    "OTHERMANAGER2": """
        ACCESSION_NUMBER SEQUENCENUMBER CIK
        FORM13FFILENUMBER CRDNUMBER SECFILENUMBER NAME
    """,

    "SIGNATURE": """
        ACCESSION_NUMBER NAME TITLE PHONE SIGNATURE
        CITY STATEORCOUNTRY SIGNATUREDATE
    """,

    "INFOTABLE": """
        ACCESSION_NUMBER INFOTABLE_SK NAMEOFISSUER
        TITLEOFCLASS CUSIP FIGI VALUE SSHPRNAMT
        SSHPRNAMTTYPE PUTCALL INVESTMENTDISCRETION
        OTHERMANAGER VOTING_AUTH_SOLE
        VOTING_AUTH_SHARED VOTING_AUTH_NONE
    """
}

SCHEMAS = {
    name: columns.split()
    for name, columns in SCHEMAS.items()
}

DATE_COLUMNS = {
    "SUBMISSION": [
        "FILING_DATE", "PERIODOFREPORT"
    ],
    "COVERPAGE": [
        "REPORTCALENDARORQUARTER",
        "DATEDENIEDEXPIRED",
        "DATEREPORTED"
    ],
    "SIGNATURE": [
        "SIGNATUREDATE"
    ]
}

NUMERIC_COLUMNS = {
    "COVERPAGE": [
        "AMENDMENTNO"
    ],
    "SUMMARYPAGE": [
        "OTHERINCLUDEDMANAGERSCOUNT",
        "TABLEENTRYTOTAL",
        "TABLEVALUETOTAL"
    ],
    "INFOTABLE": [
        "VALUE",
        "SSHPRNAMT",
        "VOTING_AUTH_SOLE",
        "VOTING_AUTH_SHARED",
        "VOTING_AUTH_NONE"
    ]
}


# ============================================================
# 3. HELPER FUNCTIONS
# ============================================================

def uri(prefix):
    return f"s3://{BUCKET}/{prefix}"


def log(message):
    print(message, flush=True)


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
        obj for obj in list_objects(prefix)
        if obj["Key"].endswith(".parquet")
    ]

    total_bytes = sum(
        obj["Size"] for obj in objects
    )

    return {
        "parquet_files": len(objects),
        "bytes": total_bytes,
        "gib": round(total_bytes / 1024**3, 4)
    }


def save_report():
    report["execution_minutes"] = round(
        (time.time() - START) / 60, 2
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


def parse_date(column):
    return F.coalesce(
        F.try_to_timestamp(
            F.upper(F.trim(F.col(column))),
            F.lit("dd-MMM-yyyy")
        ),
        F.try_to_timestamp(
            F.trim(F.col(column)),
            F.lit("yyyy-MM-dd")
        ),
        F.try_to_timestamp(
            F.trim(F.col(column)),
            F.lit("MM/dd/yyyy")
        )
    ).cast("date")


def count_if(condition):
    return F.coalesce(
        F.sum(
            F.when(condition, 1).otherwise(0)
        ),
        F.lit(0)
    )


def silver_path(table):
    return uri(
        SILVER_PREFIX + table.lower() + "/"
    )


# ============================================================
# 4. SOURCE INVENTORY VALIDATION
# ============================================================

def validate_inventory():

    table_files = defaultdict(list)
    archives = defaultdict(set)
    total_bytes = 0

    for obj in list_objects(SOURCE_PREFIX):

        key = obj["Key"]

        if not key.lower().endswith(".tsv"):
            continue

        relative = key[len(SOURCE_PREFIX):]
        parts = relative.split("/")

        if len(parts) < 2:
            raise RuntimeError(
                f"Unexpected source path: {key}"
            )

        archive = parts[0]

        table = parts[-1].rsplit(".", 1)[0].upper()

        if table not in SCHEMAS:
            raise RuntimeError(
                f"Unexpected source table: {table}"
            )

        table_files[table].append(
            {
                "path": uri(key),
                "bytes": obj["Size"],
                "archive": archive
            }
        )

        archives[archive].add(table)
        total_bytes += obj["Size"]

    total_files = sum(
        len(items) for items in table_files.values()
    )

    if len(archives) != EXPECTED_ARCHIVES:
        raise RuntimeError(
            f"Expected {EXPECTED_ARCHIVES} archives, "
            f"found {len(archives)}"
        )

    if total_files != EXPECTED_FILES:
        raise RuntimeError(
            f"Expected {EXPECTED_FILES} TSV files, "
            f"found {total_files}"
        )

    for archive, tables in archives.items():

        if tables != set(SCHEMAS):
            raise RuntimeError(
                f"Incomplete archive: {archive}"
            )

    for table in SCHEMAS:

        if len(table_files[table]) != EXPECTED_ARCHIVES:
            raise RuntimeError(
                f"Unexpected file count for {table}"
            )

    report["source_inventory"] = {
        "archives": len(archives),
        "tsv_files": total_files,
        "bytes": total_bytes,
        "gib": round(total_bytes / 1024**3, 4),
        "status": "PASSED"
    }

    log("Source inventory validation PASSED")
    log(f"Archives: {len(archives)}")
    log(f"TSV files: {total_files}")

    return table_files


# ============================================================
# 5. PROCESS EACH SEC TABLE
# ============================================================

def process_table(table, files):

    table_start = time.time()

    log("=" * 70)
    log(f"Processing table: {table}")
    log(f"Source files: {len(files)}")

    columns = SCHEMAS[table]

    schema = StructType([
        StructField(name, StringType(), True)
        for name in columns
    ] + [
        StructField("_corrupt_record", StringType(), True)
    ])

    paths = [
        item["path"] for item in files
    ]

    df = (
        spark.read
        .option("header", "true")
        .option("sep", "\t")
        .option("encoding", "UTF-8")
        .option("quote", '"')
        .option("escape", '"')
        .option("multiLine", "false")
        .option("mode", "PERMISSIVE")
        .option(
            "columnNameOfCorruptRecord",
            "_corrupt_record"
        )
        .schema(schema)
        .csv(paths)
        .withColumn(
            "source_file",
            F.input_file_name()
        )
    )

    df = df.withColumn(
        "source_archive",
        F.regexp_extract(
            "source_file",
            r"/temp/sec_13f/([^/]+)/",
            1
        )
    )

    # The source year represents the archive year,
    # not the holdings reporting year.
    df = df.withColumn(
        "source_year",
        F.regexp_extract(
            "source_archive",
            r"(20[0-9]{2})",
            1
        ).cast("int")
    )

    df = df.withColumn(
        "ACCESSION_NUMBER",
        F.trim(F.col("ACCESSION_NUMBER"))
    )

    df = df.withColumn(
        "quality_status",
        F.when(
            F.col("_corrupt_record").isNotNull(),
            "MALFORMED_TSV"
        ).when(
            F.col("ACCESSION_NUMBER").isNull()
            | ~F.col("ACCESSION_NUMBER").rlike(
                r"^[0-9]{10}-[0-9]{2}-[0-9]{6}$"
            ),
            "INVALID_ACCESSION"
        ).when(
            F.col("source_year").isNull(),
            "INVALID_SOURCE_YEAR"
        ).otherwise("VALID")
    )

    # Preserve all original fields.
    # Typed values are added as separate columns.

    for column in DATE_COLUMNS.get(table, []):

        df = df.withColumn(
            column + "_parsed",
            parse_date(column)
        )

    for column in NUMERIC_COLUMNS.get(table, []):

        df = df.withColumn(
            column + "_numeric",
            F.expr(
                f"try_cast(trim(`{column}`) "
                "as decimal(38, 6))"
            )
        )

    if "CIK" in columns:

        df = df.withColumn(
            "cik_normalized",
            F.when(
                F.trim(F.col("CIK")).rlike(
                    r"^[0-9]{1,10}$"
                ),
                F.lpad(
                    F.trim(F.col("CIK")), 10, "0"
                )
            )
        )

    if table == "INFOTABLE":

        df = (
            df.withColumn(
                "cusip_normalized",
                F.upper(F.trim(F.col("CUSIP")))
            )
            .withColumn(
                "cusip_format_valid",
                F.coalesce(
                    F.col("cusip_normalized").rlike(
                        r"^[A-Z0-9]{9}$"
                    ),
                    F.lit(False)
                )
            )
            .withColumn(
                "position_type",
                F.when(
                    F.upper(F.trim(F.col("PUTCALL")))
                    == "PUT",
                    "PUT_OPTION"
                ).when(
                    F.upper(F.trim(F.col("PUTCALL")))
                    == "CALL",
                    "CALL_OPTION"
                ).when(
                    F.upper(
                        F.trim(F.col("SSHPRNAMTTYPE"))
                    ) == "SH",
                    "SHARES"
                ).when(
                    F.upper(
                        F.trim(F.col("SSHPRNAMTTYPE"))
                    ) == "PRN",
                    "PRINCIPAL"
                ).otherwise("OTHER")
            )
        )

    df = df.persist(StorageLevel.DISK_ONLY)

    metrics = [
        F.count("*").alias("source_rows"),

        count_if(
            F.col("quality_status") != "VALID"
        ).alias("quarantined_rows")
    ]

    for column in DATE_COLUMNS.get(table, []):

        metrics.append(
            count_if(
                F.col(column).isNotNull()
                & (F.trim(F.col(column)) != "")
                & F.col(column + "_parsed").isNull()
            ).alias(column + "_conversion_failures")
        )

    for column in NUMERIC_COLUMNS.get(table, []):

        metrics.append(
            count_if(
                F.col(column).isNotNull()
                & (F.trim(F.col(column)) != "")
                & F.col(column + "_numeric").isNull()
            ).alias(column + "_conversion_failures")
        )

    stats = df.agg(*metrics).first().asDict()

    source_rows = stats["source_rows"]
    quarantine_rows = stats["quarantined_rows"]

    log(f"Source rows: {source_rows:,}")
    log(f"Quarantined rows: {quarantine_rows:,}")

    if quarantine_rows > 0:

        (
            df.filter(
                F.col("quality_status") != "VALID"
            )
            .write
            .mode("overwrite")
            .parquet(
                uri(
                    QUARANTINE_PREFIX
                    + table.lower()
                    + "/"
                )
            )
        )

        report["warnings"].append(
            f"{table}: {quarantine_rows} "
            "records quarantined"
        )

    valid = (
        df.filter(
            F.col("quality_status") == "VALID"
        )
        .drop("_corrupt_record", "quality_status")
    )

    partitions = 128 if table == "INFOTABLE" else 32

    (
        valid.repartition(
            partitions,
            "source_year",
            "ACCESSION_NUMBER"
        )
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("source_year")
        .parquet(silver_path(table))
    )

    df.unpersist()

    output_rows = (
        spark.read.parquet(silver_path(table))
        .count()
    )

    if source_rows != output_rows + quarantine_rows:

        raise RuntimeError(
            f"Row reconciliation failed for {table}"
        )

    conversion_failures = {
        key: value
        for key, value in stats.items()
        if key.endswith("_conversion_failures")
    }

    if any(conversion_failures.values()):

        report["warnings"].append(
            f"{table}: field conversion failures"
        )

    report["tables"][table] = {
        "source_files": len(files),
        "source_bytes": sum(
            item["bytes"] for item in files
        ),
        "source_rows": source_rows,
        "quarantined_rows": quarantine_rows,
        "silver_output_rows": output_rows,
        "conversion_failures": conversion_failures,
        "row_reconciliation": "PASSED",
        "storage": storage_stats(
            SILVER_PREFIX + table.lower() + "/"
        ),
        "execution_minutes": round(
            (time.time() - table_start) / 60, 2
        )
    }

    log(f"{table}: PASSED")
    log(f"Silver output rows: {output_rows:,}")


# ============================================================
# 6. SAFE FILING METADATA
# ============================================================

def unique_metadata(df, fields, label):

    selected = (
        df.select("ACCESSION_NUMBER", *fields)
        .dropDuplicates()
    )

    conflicts = (
        selected.groupBy("ACCESSION_NUMBER")
        .count()
        .filter(F.col("count") > 1)
        .select("ACCESSION_NUMBER")
    )

    conflict_count = conflicts.count()

    report[label + "_conflicting_keys"] = conflict_count

    if conflict_count > 0:

        report["warnings"].append(
            f"{label}: {conflict_count} conflicting keys"
        )

        (
            selected.join(
                conflicts,
                "ACCESSION_NUMBER",
                "inner"
            )
            .write
            .mode("overwrite")
            .parquet(
                uri(
                    QUARANTINE_PREFIX
                    + label
                    + "_conflicting_keys/"
                )
            )
        )

    return selected.join(
        conflicts,
        "ACCESSION_NUMBER",
        "left_anti"
    )


# ============================================================
# 7. ENRICH INSTITUTIONAL HOLDINGS
# ============================================================

def enrich_holdings():

    log("=" * 70)
    log("Building enriched institutional holdings")

    submission = spark.read.parquet(
        silver_path("SUBMISSION")
    )

    cover = spark.read.parquet(
        silver_path("COVERPAGE")
    )

    summary = spark.read.parquet(
        silver_path("SUMMARYPAGE")
    )

    holdings = spark.read.parquet(
        silver_path("INFOTABLE")
    )

    submission = unique_metadata(
        submission,
        [
            "FILING_DATE_parsed",
            "PERIODOFREPORT_parsed",
            "SUBMISSIONTYPE",
            "cik_normalized"
        ],
        "submission"
    )

    submission = (
        submission
        .withColumnRenamed(
            "FILING_DATE_parsed", "filing_date"
        )
        .withColumnRenamed(
            "PERIODOFREPORT_parsed", "report_date"
        )
        .withColumnRenamed(
            "cik_normalized", "manager_cik"
        )
        .withColumn(
            "submission_metadata_present",
            F.lit(True)
        )
    )

    cover = unique_metadata(
        cover,
        [
            "FILINGMANAGER_NAME",
            "REPORTCALENDARORQUARTER_parsed",
            "ISAMENDMENT",
            "AMENDMENTNO_numeric",
            "AMENDMENTTYPE",
            "REPORTTYPE",
            "FORM13FFILENUMBER",
            "CONFDENIEDEXPIRED"
        ],
        "coverpage"
    )

    cover = cover.withColumn(
        "cover_metadata_present",
        F.lit(True)
    )

    summary = unique_metadata(
        summary,
        [
            "TABLEENTRYTOTAL_numeric",
            "TABLEVALUETOTAL_numeric",
            "ISCONFIDENTIALOMITTED"
        ],
        "summarypage"
    )

    summary = summary.withColumn(
        "summary_metadata_present",
        F.lit(True)
    )

    metadata = (
        submission
        .join(cover, "ACCESSION_NUMBER", "full_outer")
        .join(summary, "ACCESSION_NUMBER", "full_outer")
    )

    enriched = holdings.join(
        metadata,
        "ACCESSION_NUMBER",
        "left"
    )

    enriched = (
        enriched
        .withColumn(
            "report_year",
            F.year("report_date")
        )
        .withColumn(
            "report_quarter",
            F.quarter("report_date")
        )
        .withColumn(
            "filing_delay_days",
            F.datediff("filing_date", "report_date")
        )
        .withColumn(
            "reported_value_raw",
            F.col("VALUE_numeric")
        )
        .withColumn(
            "expected_value_multiplier",
            F.when(
                F.col("filing_date")
                < F.lit("2023-01-03").cast("date"),
                F.lit(1000)
            ).when(
                F.col("filing_date")
                >= F.lit("2023-01-03").cast("date"),
                F.lit(1)
            )
        )
        .withColumn(
            "value_usd_candidate",
            F.col("reported_value_raw")
            * F.col("expected_value_multiplier")
        )
        .withColumn(
            "value_unit_status",
            F.lit("FILING_DATE_RULE_UNVERIFIED")
        )
        .withColumn(
            "is_amended_filing",
            F.coalesce(
                F.upper(F.col("ISAMENDMENT")) == "Y",
                F.lit(False)
            )
            | F.coalesce(
                F.col("SUBMISSIONTYPE").endswith("/A"),
                F.lit(False)
            )
        )
    )

    enriched = enriched.withColumn(
        "analytics_candidate",
        F.col("cusip_format_valid")
        & F.col("manager_cik").isNotNull()
        & F.col("filing_date").isNotNull()
        & F.col("report_date").isNotNull()
        & (F.col("filing_delay_days") >= 0)
        & (
            F.col("report_date")
            >= F.lit("2006-01-01").cast("date")
        )
        & (
            F.col("filing_date")
            <= F.current_date()
        )
        & (F.col("position_type") == "SHARES")
        & (F.col("SSHPRNAMT_numeric") >= 0)
        & (F.col("reported_value_raw") >= 0)
        & F.col("SUBMISSIONTYPE").isin(
            "13F-HR", "13F-HR/A"
        )
    )

    enriched = enriched.withColumn(
        "analytics_candidate",
        F.coalesce(
            F.col("analytics_candidate"),
            F.lit(False)
        )
    )

    (
        enriched.repartition(
            128,
            "report_year",
            "ACCESSION_NUMBER"
        )
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("report_year")
        .parquet(uri(ENRICHED_PREFIX))
    )

    output = spark.read.parquet(
        uri(ENRICHED_PREFIX)
    )

    stats = output.agg(

        F.count("*").alias(
            "output_holdings"
        ),

        F.countDistinct(
            "ACCESSION_NUMBER"
        ).alias("unique_holding_filings"),

        F.countDistinct(
            "manager_cik"
        ).alias("unique_manager_ciks"),

        F.countDistinct(
            "cusip_normalized"
        ).alias("unique_cusips"),

        F.countDistinct(
            F.when(
                F.col("cusip_format_valid"),
                F.col("cusip_normalized")
            )
        ).alias("unique_valid_format_cusips"),

        count_if(
            F.col("cusip_format_valid")
        ).alias("valid_format_cusip_rows"),

        count_if(
            ~F.col("cusip_format_valid")
        ).alias("invalid_format_cusip_rows"),

        count_if(
            F.col(
                "submission_metadata_present"
            ).isNull()
        ).alias("missing_submission_metadata"),

        count_if(
            F.col(
                "cover_metadata_present"
            ).isNull()
        ).alias("missing_cover_metadata"),

        count_if(
            F.col(
                "summary_metadata_present"
            ).isNull()
        ).alias("missing_summary_metadata"),

        count_if(
            F.col("filing_delay_days") < 0
        ).alias("negative_filing_delay"),

        count_if(
            F.col("is_amended_filing")
        ).alias("amended_holding_rows"),

        count_if(
            F.col("analytics_candidate")
        ).alias("analytics_candidates"),

        count_if(
            F.col("report_date").isNotNull()
            & F.col(
                "REPORTCALENDARORQUARTER_parsed"
            ).isNotNull()
            & (
                F.col("report_date")
                != F.col(
                    "REPORTCALENDARORQUARTER_parsed"
                )
            )
        ).alias("report_period_conflicts"),

        F.min("filing_date").alias(
            "earliest_filing_date"
        ),

        F.max("filing_date").alias(
            "latest_filing_date"
        ),

        F.min("report_date").alias(
            "earliest_report_date"
        ),

        F.max("report_date").alias(
            "latest_report_date"
        )

    ).first().asDict()

    expected = report["tables"][
        "INFOTABLE"
    ]["silver_output_rows"]

    actual = stats["output_holdings"]

    if expected != actual:

        raise RuntimeError(
            "Enriched holdings join multiplied "
            "or lost records"
        )

    report["enriched_holdings"] = {
        "expected_holdings": expected,
        "output_holdings": actual,
        "join_reconciliation": "PASSED",
        "statistics": stats,
        "storage": storage_stats(ENRICHED_PREFIX)
    }

    for field in [
        "missing_submission_metadata",
        "missing_cover_metadata",
        "missing_summary_metadata",
        "negative_filing_delay",
        "report_period_conflicts",
        "invalid_format_cusip_rows"
    ]:

        if stats[field] > 0:

            report["warnings"].append(
                f"{field}: {stats[field]}"
            )

    report["position_statistics"] = [
        row.asDict()
        for row in (
            output.groupBy("position_type")
            .count()
            .orderBy("position_type")
            .collect()
        )
    ]

    report["yearly_statistics"] = [
        row.asDict()
        for row in (
            output.groupBy("report_year")
            .agg(
                F.count("*").alias("holdings"),
                count_if(
                    F.col("analytics_candidate")
                ).alias("analytics_candidates")
            )
            .orderBy("report_year")
            .collect()
        )
    ]

    log("Institutional holdings join PASSED")
    log(f"Expected holdings: {expected:,}")
    log(f"Output holdings: {actual:,}")


# ============================================================
# 8. EXECUTE COMPLETE PIPELINE
# ============================================================

try:

    log("=" * 70)
    log("TRADESIGNAL - SILVER SEC FORM 13F")
    log(f"Run ID: {RUN_ID}")
    log(f"Spark version: {spark.version}")
    log("=" * 70)

    inventory = validate_inventory()

    processing_order = [
        "SUBMISSION",
        "COVERPAGE",
        "SUMMARYPAGE",
        "OTHERMANAGER",
        "OTHERMANAGER2",
        "SIGNATURE",
        "INFOTABLE"
    ]

    for table in processing_order:

        process_table(
            table,
            inventory[table]
        )

    actual_source_holdings = report["tables"][
        "INFOTABLE"
    ]["source_rows"]

    report["local_holding_count_comparison"] = {
        "expected": EXPECTED_HOLDINGS,
        "actual": actual_source_holdings,
        "difference": (
            actual_source_holdings
            - EXPECTED_HOLDINGS
        )
    }

    if actual_source_holdings != EXPECTED_HOLDINGS:

        report["warnings"].append(
            "Spark parsed holding count differs "
            "from the local Python inventory"
        )

    source_rows = sum(
        table["source_rows"]
        for table in report["tables"].values()
    )

    silver_rows = sum(
        table["silver_output_rows"]
        for table in report["tables"].values()
    )

    quarantine_rows = sum(
        table["quarantined_rows"]
        for table in report["tables"].values()
    )

    if source_rows != silver_rows + quarantine_rows:

        raise RuntimeError(
            "Overall row reconciliation failed"
        )

    report["overall_reconciliation"] = {
        "source_rows": source_rows,
        "silver_rows": silver_rows,
        "quarantined_rows": quarantine_rows,
        "status": "PASSED"
    }

    enrich_holdings()

    raw_bytes = report["source_inventory"]["bytes"]

    silver_bytes = sum(
        table["storage"]["bytes"]
        for table in report["tables"].values()
    )

    report["silver_storage"] = {
        "bytes": silver_bytes,
        "gib": round(silver_bytes / 1024**3, 4),
        "parquet_files": sum(
            table["storage"]["parquet_files"]
            for table in report["tables"].values()
        ),
        "raw_to_curated_size_ratio": (
            round(raw_bytes / silver_bytes, 4)
            if silver_bytes else None
        ),
        "storage_reduction_percent": (
            round(
                (1 - silver_bytes / raw_bytes) * 100,
                4
            )
            if raw_bytes else None
        ),
        "compression": "snappy",
        "partition_column": "source_year"
    }

    report["limitations"] = [
        "CUSIP validation checks format, not checksum.",
        "CUSIP-to-ticker mapping is deferred.",
        "Historical ticker identity remains unverified.",
        "Value normalization is preliminary and must "
        "be verified against applicable SEC filing rules.",
        "Original and amended filings are preserved.",
        "Restatement and new-holdings amendment "
        "reconciliation is deferred to Gold.",
        "Other manager tables are preserved separately "
        "to avoid multiplying holding records.",
        "Missing filings must not be interpreted as exits.",
        "Share changes are not necessarily purchases "
        "or sales because corporate actions can intervene.",
        "Acceptance timestamps are unavailable.",
        "Summary-page entry and value reconciliation "
        "will be performed before Gold aggregation.",
        "Source counts represent parsed TSV records.",
        "Analytics candidates are preliminary."
    ]

    report["warnings"].append(
        "Value units and amendment reconciliation "
        "require Gold-layer validation"
    )

    report["status"] = (
        "PASSED_WITH_WARNINGS"
        if report["warnings"]
        else "PASSED"
    )

    job.commit()

    save_report()

    log("=" * 70)
    log("SEC FORM 13F SILVER PROCESSING COMPLETED")
    log("=" * 70)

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
