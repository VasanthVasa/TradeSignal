import sys
import json
import time
import boto3

from datetime import datetime, timezone

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window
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
spark.conf.set("spark.sql.shuffle.partitions", "128")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

spark.conf.set(
    "spark.sql.adaptive.coalescePartitions.enabled",
    "true"
)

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

STOCK_SOURCE = "silver/stock_prices/"
MARKET_SOURCE = "silver/market_benchmark/"

STOCK_OUTPUT = "gold/stock_returns/"
MARKET_OUTPUT = "gold/market_returns/"
CALENDAR_OUTPUT = "gold/trading_calendar/"
SUMMARY_OUTPUT = "gold/stock_return_coverage/"

REPORT_PREFIX = (
    f"reports/gold/stock_returns/{RUN_ID}/"
)

EXPECTED_STOCK_ROWS = 28380310
EXPECTED_TICKERS = 13405
EXPECTED_MARKET_ROWS = 5477
EXPECTED_RESEARCH_ROWS = 26518511

RESEARCH_START = "2006-01-01"
RESEARCH_END = "2026-12-31"

HORIZONS = [1, 7, 30, 90]

s3 = boto3.client(
    "s3",
    region_name=REGION
)

report = {
    "run_id": RUN_ID,
    "job_name": args["JOB_NAME"],
    "spark_version": spark.version,
    "status": "RUNNING",
    "source_validation": {},
    "market_returns": {},
    "stock_returns": {},
    "return_coverage": {},
    "validation": {},
    "warnings": [],
    "datasets": {}
}


# ============================================================
# 2. HELPER FUNCTIONS
# ============================================================

def log(message):

    print(message, flush=True)


def uri(prefix):

    return f"s3://{BUCKET}/{prefix}"


def count_if(condition):

    return F.coalesce(
        F.sum(
            F.when(condition, 1).otherwise(0)
        ),
        F.lit(0)
    )


def percentage(numerator, denominator):

    if not denominator:
        return 0.0

    return round(
        numerator * 100.0 / denominator,
        4
    )


def list_objects(prefix):

    paginator = s3.get_paginator(
        "list_objects_v2"
    )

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
        "mib": round(
            total_bytes / 1024**2, 4
        ),
        "gib": round(
            total_bytes / 1024**3, 4
        )
    }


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

    log(
        json.dumps(
            report,
            indent=2,
            default=str
        )
    )

    log(
        "Validation report: "
        + uri(
            REPORT_PREFIX
            + "validation_summary.json"
        )
    )


def validate_columns(df, required, name):

    missing = set(required) - set(df.columns)

    if missing:

        raise RuntimeError(
            f"{name}: missing columns "
            f"{sorted(missing)}. "
            f"Available columns: {df.columns}"
        )


def valid_price(column):

    return (
        column.isNotNull()
        & ~F.isnan(column)
        & (column > 0)
        & (F.abs(column) < float("inf"))
    )


def safe_return(start_price, end_price):

    return F.when(
        valid_price(start_price)
        & valid_price(end_price),
        end_price / start_price - F.lit(1.0)
    )


def in_research_period():

    return F.col("trade_date").between(
        F.lit(RESEARCH_START).cast("date"),
        F.lit(RESEARCH_END).cast("date")
    )


def write_small_dataset(df, prefix, name):

    expected = df.count()

    (
        df.coalesce(1)
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(uri(prefix))
    )

    actual = spark.read.parquet(
        uri(prefix)
    ).count()

    if expected != actual:

        raise RuntimeError(
            f"{name}: output count mismatch"
        )

    report["datasets"][name] = {
        "source_rows": expected,
        "output_rows": actual,
        "row_reconciliation": "PASSED",
        "path": uri(prefix),
        "storage": storage_stats(prefix)
    }


# ============================================================
# 3. LOAD AND VALIDATE SILVER STOCK PRICES
# ============================================================

def load_stock_prices():

    log("=" * 75)
    log("Loading Silver stock prices")

    source = (
        spark.read.parquet(uri(STOCK_SOURCE))
        .withColumnRenamed("close_price", "close")
    )

    validate_columns(
        source,
        [
            "ticker",
            "trade_date",
            "close"
        ],
        "Silver stock prices"
    )

    # Preserve the existing Silver columns.

    prices = (
        source
        .withColumn(
            "ticker",
            F.upper(
                F.trim(F.col("ticker"))
            )
        )
        .withColumn(
            "trade_date",
            F.col("trade_date").cast("date")
        )
        .withColumn(
            "close",
            F.col("close").cast("double")
        )
        .withColumn(
            "year",
            F.year("trade_date")
        )
        .persist(StorageLevel.DISK_ONLY)
    )

    stats = prices.agg(

        F.count("*").alias(
            "source_rows"
        ),

        F.countDistinct("ticker").alias(
            "unique_tickers"
        ),

        F.min("trade_date").alias(
            "earliest_trade_date"
        ),

        F.max("trade_date").alias(
            "latest_trade_date"
        ),

        count_if(
            in_research_period()
        ).alias("research_period_rows"),

        count_if(
            F.col("ticker").isNull()
            | (F.col("ticker") == "")
            | F.col("trade_date").isNull()
            | ~valid_price(F.col("close"))
        ).alias("invalid_records")

    ).first().asDict()

    report["source_validation"][
        "stock_prices"
    ] = stats

    if stats["source_rows"] != EXPECTED_STOCK_ROWS:

        raise RuntimeError(
            "Stock source row count mismatch"
        )

    if stats["unique_tickers"] != EXPECTED_TICKERS:

        raise RuntimeError(
            "Stock ticker count mismatch"
        )

    if (
        stats["research_period_rows"]
        != EXPECTED_RESEARCH_ROWS
    ):

        raise RuntimeError(
            "Research period row count mismatch"
        )

    if stats["invalid_records"] > 0:

        raise RuntimeError(
            "Invalid records detected in Silver prices"
        )

    duplicate_keys = (
        prices.groupBy(
            "ticker",
            "trade_date"
        )
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    report["source_validation"][
        "duplicate_stock_date_keys"
    ] = duplicate_keys

    if duplicate_keys > 0:

        raise RuntimeError(
            "Duplicate ticker/date keys detected"
        )

    log(
        f"Stock records validated: "
        f"{stats['source_rows']:,}"
    )

    log(
        f"Unique tickers: "
        f"{stats['unique_tickers']:,}"
    )

    return prices


# ============================================================
# 4. LOAD SPY BENCHMARK
# ============================================================

def load_market_prices():

    log("=" * 75)
    log("Loading SPY market benchmark")

    source = (
        spark.read.parquet(uri(MARKET_SOURCE))
        .withColumnRenamed("close_price", "close")
    )

    validate_columns(
        source,
        [
            "ticker",
            "trade_date",
            "close"
        ],
        "SPY benchmark"
    )

    market = (
        source
        .filter(
            F.upper(
                F.trim(F.col("ticker"))
            ) == "SPY"
        )
        .select(
            F.col("trade_date")
            .cast("date")
            .alias("trade_date"),

            F.col("close")
            .cast("double")
            .alias("market_close")
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    stats = market.agg(

        F.count("*").alias(
            "source_rows"
        ),

        F.countDistinct("trade_date").alias(
            "unique_dates"
        ),

        F.min("trade_date").alias(
            "earliest_date"
        ),

        F.max("trade_date").alias(
            "latest_date"
        ),

        count_if(
            F.col("trade_date").isNull()
            | ~valid_price(
                F.col("market_close")
            )
        ).alias("invalid_records")

    ).first().asDict()

    report["source_validation"][
        "market_prices"
    ] = stats

    if stats["source_rows"] != EXPECTED_MARKET_ROWS:

        raise RuntimeError(
            "SPY benchmark row count mismatch"
        )

    if stats["source_rows"] != stats["unique_dates"]:

        raise RuntimeError(
            "Duplicate SPY trading dates detected"
        )

    if stats["invalid_records"] > 0:

        raise RuntimeError(
            "Invalid SPY benchmark records"
        )

    log(
        f"SPY benchmark records validated: "
        f"{stats['source_rows']:,}"
    )

    return market


# ============================================================
# 5. CREATE COMMON MARKET TRADING CALENDAR
# ============================================================

def build_market_calendar(market):

    log("=" * 75)
    log("Building common market trading calendar")

    calendar_window = Window.orderBy(
        "trade_date"
    )

    calendar = market.withColumn(

        "market_session_id",

        F.row_number().over(
            calendar_window
        ).cast("long")
    )

    calendar = calendar.withColumn(

        "previous_market_date",

        F.lag(
            "trade_date", 1
        ).over(calendar_window)
    )

    calendar = calendar.withColumn(

        "previous_market_close",

        F.lag(
            "market_close", 1
        ).over(calendar_window)
    )

    calendar = calendar.withColumn(

        "market_daily_return",

        safe_return(
            F.col("previous_market_close"),
            F.col("market_close")
        )
    )

    for horizon in HORIZONS:

        calendar = (
            calendar
            .withColumn(

                f"target_date_{horizon}d",

                F.lead(
                    "trade_date",
                    horizon
                ).over(calendar_window)
            )
            .withColumn(

                f"target_session_{horizon}d",

                F.lead(
                    "market_session_id",
                    horizon
                ).over(calendar_window)
            )
            .withColumn(

                f"market_future_close_{horizon}d",

                F.lead(
                    "market_close",
                    horizon
                ).over(calendar_window)
            )
            .withColumn(

                f"market_return_{horizon}d",

                safe_return(
                    F.col("market_close"),
                    F.col(
                        f"market_future_close_{horizon}d"
                    )
                )
            )
        )

    volatility_window = (
        Window.orderBy("market_session_id")
        .rowsBetween(-19, 0)
    )

    calendar = calendar.withColumn(

        "market_volatility_observations_20d",

        F.count(
            "market_daily_return"
        ).over(volatility_window)
    )

    calendar = calendar.withColumn(

        "market_volatility_20d",

        F.when(
            F.col(
                "market_volatility_observations_20d"
            ) == 20,

            F.stddev_samp(
                "market_daily_return"
            ).over(volatility_window)
        )
    )

    calendar = calendar.persist(
        StorageLevel.MEMORY_AND_DISK
    )

    stats = calendar.agg(

        F.count("*").alias("market_sessions"),

        F.min("trade_date").alias(
            "first_market_session"
        ),

        F.max("trade_date").alias(
            "last_market_session"
        ),

        F.min("market_session_id").alias(
            "minimum_session_id"
        ),

        F.max("market_session_id").alias(
            "maximum_session_id"
        ),

        *[
            count_if(
                F.col(
                    f"market_return_{h}d"
                ).isNotNull()
            ).alias(
                f"available_market_returns_{h}d"
            )

            for h in HORIZONS
        ]

    ).first().asDict()

    if stats["market_sessions"] != EXPECTED_MARKET_ROWS:

        raise RuntimeError(
            "Market calendar count mismatch"
        )

    for horizon in HORIZONS:

        expected = EXPECTED_MARKET_ROWS - horizon

        actual = stats[
            f"available_market_returns_{horizon}d"
        ]

        if expected != actual:

            raise RuntimeError(
                f"Unexpected SPY return coverage "
                f"for horizon {horizon}"
            )

    report["market_returns"] = stats

    calendar_fields = [

        "trade_date",
        "market_session_id",
        "previous_market_date",

        *[
            f"target_date_{h}d"
            for h in HORIZONS
        ],

        *[
            f"target_session_{h}d"
            for h in HORIZONS
        ]
    ]

    write_small_dataset(

        calendar.select(*calendar_fields),

        CALENDAR_OUTPUT,

        "trading_calendar"
    )

    write_small_dataset(

        calendar,

        MARKET_OUTPUT,

        "market_returns"
    )

    log("Market calendar completed")

    return calendar


# ============================================================
# 6. ALIGN STOCK PRICES TO MARKET SESSIONS
# ============================================================

def align_stock_prices(prices, calendar):

    log("=" * 75)
    log("Aligning stock prices with market calendar")

    calendar_lookup = calendar.select(

        "trade_date",
        "market_session_id",
        "market_close",
        "market_daily_return",

        *[
            f"target_date_{h}d"
            for h in HORIZONS
        ],

        *[
            f"target_session_{h}d"
            for h in HORIZONS
        ],

        *[
            f"market_return_{h}d"
            for h in HORIZONS
        ]
    )

    aligned = (
        prices.join(

            F.broadcast(calendar_lookup),

            "trade_date",

            "left"
        )
        .withColumn(

            "market_calendar_available",

            F.col(
                "market_session_id"
            ).isNotNull()
        )
        .withColumn(

            "is_research_period",

            in_research_period()
        )
    )

    aligned = aligned.persist(
        StorageLevel.DISK_ONLY
    )

    stats = aligned.agg(

        F.count("*").alias(
            "aligned_rows"
        ),

        count_if(
            F.col("market_calendar_available")
        ).alias("market_calendar_matched_rows"),

        count_if(
            ~F.col("market_calendar_available")
        ).alias("market_calendar_unmatched_rows"),

        count_if(
            F.col("is_research_period")
            & F.col("market_calendar_available")
        ).alias("research_calendar_matched_rows"),

        count_if(
            F.col("is_research_period")
            & ~F.col("market_calendar_available")
        ).alias("research_calendar_unmatched_rows")

    ).first().asDict()

    if stats["aligned_rows"] != EXPECTED_STOCK_ROWS:

        raise RuntimeError(
            "Market calendar join multiplied "
            "or lost stock records"
        )

    report["validation"][
        "market_calendar_join"
    ] = {

        **stats,

        "row_reconciliation": "PASSED"
    }

    log(
        f"Market calendar matched rows: "
        f"{stats['market_calendar_matched_rows']:,}"
    )

    return aligned


# ============================================================
# 7. CALCULATE EXACT MARKET-SESSION RETURNS
# ============================================================

def calculate_stock_returns(aligned):

    log("=" * 75)
    log("Calculating stock returns")

    # A RANGE window uses the market session ID.
    #
    # Unlike lead() over available stock rows,
    # it does not silently skip missing market sessions.
    #
    # Example:
    # A 7-day return requires the stock price at
    # market_session_id + 7.

    matched = aligned.filter(
        F.col("market_calendar_available")
    )

    unmatched = aligned.filter(
        ~F.col("market_calendar_available")
    )

    base_window = (
        Window.partitionBy("ticker")
        .orderBy("market_session_id")
    )

    previous_session_window = (
        base_window.rangeBetween(-1, -1)
    )

    matched = matched.withColumn(

        "previous_session_close",

        F.max("close").over(
            previous_session_window
        )
    )

    matched = matched.withColumn(

        "daily_return",

        safe_return(
            F.col("previous_session_close"),
            F.col("close")
        )
    )

    for horizon in HORIZONS:

        log(
            f"Preparing {horizon}-session returns"
        )

        future_window = (
            base_window.rangeBetween(
                horizon,
                horizon
            )
        )

        matched = matched.withColumn(

            f"future_close_{horizon}d",

            F.max("close").over(
                future_window
            )
        )

        matched = matched.withColumn(

            f"stock_return_{horizon}d",

            safe_return(

                F.col("close"),

                F.col(
                    f"future_close_{horizon}d"
                )
            )
        )

        matched = matched.withColumn(

            f"abnormal_return_{horizon}d",

            F.when(

                F.col(
                    f"stock_return_{horizon}d"
                ).isNotNull()

                & F.col(
                    f"market_return_{horizon}d"
                ).isNotNull(),

                F.col(
                    f"stock_return_{horizon}d"
                )

                - F.col(
                    f"market_return_{horizon}d"
                )
            )
        )

        matched = matched.withColumn(

            f"return_status_{horizon}d",

            F.when(

                F.col(
                    f"target_date_{horizon}d"
                ).isNull(),

                "BEYOND_AVAILABLE_MARKET_HISTORY"

            ).when(

                F.col(
                    f"future_close_{horizon}d"
                ).isNull(),

                "MISSING_TARGET_STOCK_PRICE"

            ).when(

                F.col(
                    f"market_return_{horizon}d"
                ).isNull(),

                "MISSING_BENCHMARK_RETURN"

            ).when(

                F.col(
                    f"abnormal_return_{horizon}d"
                ).isNotNull(),

                "AVAILABLE"

            ).otherwise(

                "UNAVAILABLE"
            )
        )

    # Rolling volatility uses 20 market sessions.
    # Require all 20 daily returns.

    volatility_window = (
        base_window.rangeBetween(-19, 0)
    )

    matched = matched.withColumn(

        "volatility_observations_20d",

        F.count(
            "daily_return"
        ).over(volatility_window)
    )

    matched = matched.withColumn(

        "volatility_20d",

        F.when(

            F.col(
                "volatility_observations_20d"
            ) == 20,

            F.stddev_samp(
                "daily_return"
            ).over(volatility_window)
        )
    )

    matched = matched.withColumn(

        "annualized_volatility_20d",

        F.col("volatility_20d")
        * F.sqrt(F.lit(252.0))
    )

    # Preserve historical stock rows outside the
    # available SPY market calendar.
    #
    # Do not fabricate benchmark-adjusted returns.

    unmatched = (
        unmatched
        .withColumn(

            "previous_session_close",

            F.lit(None).cast("double")
        )
        .withColumn(

            "daily_return",

            F.lit(None).cast("double")
        )
        .withColumn(

            "volatility_observations_20d",

            F.lit(None).cast("long")
        )
        .withColumn(

            "volatility_20d",

            F.lit(None).cast("double")
        )
        .withColumn(

            "annualized_volatility_20d",

            F.lit(None).cast("double")
        )
    )

    for horizon in HORIZONS:

        unmatched = (
            unmatched
            .withColumn(

                f"future_close_{horizon}d",

                F.lit(None).cast("double")
            )
            .withColumn(

                f"stock_return_{horizon}d",

                F.lit(None).cast("double")
            )
            .withColumn(

                f"abnormal_return_{horizon}d",

                F.lit(None).cast("double")
            )
            .withColumn(

                f"return_status_{horizon}d",

                F.lit("NO_MARKET_CALENDAR_DATE")
            )
        )

    output = matched.unionByName(

        unmatched,

        allowMissingColumns=True
    )

    output = (
        output
        .withColumn(

            "price_adjustment_status",

            F.lit("UNVERIFIED")
        )
        .withColumn(

            "return_method",

            F.lit(
                "EXACT_SPY_MARKET_SESSION_CLOSE_TO_CLOSE"
            )
        )
        .withColumn(

            "return_unit",

            F.lit("DECIMAL")
        )
    )

    return output


# ============================================================
# 8. WRITE GOLD STOCK RETURN DATASET
# ============================================================

def write_stock_returns(output):

    log("=" * 75)
    log("Writing Gold stock returns")

    (
        output
        .repartition(

            128,

            "year",

            "ticker"
        )
        .sortWithinPartitions(

            "ticker",

            "trade_date"
        )
        .write
        .mode("overwrite")
        .option("compression", "snappy")
        .option("maxRecordsPerFile", 1000000)
        .partitionBy("year")
        .parquet(uri(STOCK_OUTPUT))
    )

    log("Gold stock return Parquet write completed")

    result = spark.read.parquet(
        uri(STOCK_OUTPUT)
    )

    return result


# ============================================================
# 9. VALIDATE GOLD STOCK RETURNS
# ============================================================

def validate_stock_returns(result):

    log("=" * 75)
    log("Validating Gold stock returns")

    metrics = [

        F.count("*").alias(
            "output_rows"
        ),

        F.countDistinct("ticker").alias(
            "unique_tickers"
        ),

        F.min("trade_date").alias(
            "earliest_trade_date"
        ),

        F.max("trade_date").alias(
            "latest_trade_date"
        ),

        count_if(
            F.col("is_research_period")
        ).alias("research_period_rows"),

        count_if(
            F.col("daily_return").isNotNull()
        ).alias("available_daily_returns"),

        count_if(
            F.col("volatility_20d").isNotNull()
        ).alias("available_volatility_records")
    ]

    for horizon in HORIZONS:

        stock_return = F.col(
            f"stock_return_{horizon}d"
        )

        market_return = F.col(
            f"market_return_{horizon}d"
        )

        abnormal_return = F.col(
            f"abnormal_return_{horizon}d"
        )

        future_close = F.col(
            f"future_close_{horizon}d"
        )

        target_date = F.col(
            f"target_date_{horizon}d"
        )

        status = F.col(
            f"return_status_{horizon}d"
        )

        metrics.extend([

            count_if(
                stock_return.isNotNull()
            ).alias(
                f"available_stock_returns_{horizon}d"
            ),

            count_if(
                abnormal_return.isNotNull()
            ).alias(
                f"available_abnormal_returns_{horizon}d"
            ),

            count_if(
                F.col("is_research_period")
                & abnormal_return.isNotNull()
            ).alias(
                f"research_abnormal_returns_{horizon}d"
            ),

            count_if(
                stock_return < -1.0
            ).alias(
                f"impossible_negative_returns_{horizon}d"
            ),

            count_if(
                stock_return.isNotNull()
                & (
                    target_date.isNull()
                    | future_close.isNull()
                )
            ).alias(
                f"missing_target_errors_{horizon}d"
            ),

            count_if(
                target_date.isNotNull()
                & (
                    target_date
                    <= F.col("trade_date")
                )
            ).alias(
                f"invalid_target_dates_{horizon}d"
            ),

            count_if(
                abnormal_return.isNotNull()
                & (
                    stock_return.isNull()
                    | market_return.isNull()
                    | (
                        F.abs(
                            abnormal_return
                            - (
                                stock_return
                                - market_return
                            )
                        ) > 1e-10
                    )
                )
            ).alias(
                f"abnormal_return_errors_{horizon}d"
            ),

            count_if(
                (status == "AVAILABLE")
                != abnormal_return.isNotNull()
            ).alias(
                f"return_status_errors_{horizon}d"
            ),

            count_if(
                (F.col("ticker") == "SPY")
                & abnormal_return.isNotNull()
                & (
                    F.abs(abnormal_return)
                    > 1e-10
                )
            ).alias(
                f"spy_self_comparison_errors_{horizon}d"
            ),

            count_if(
                F.col("is_research_period")
                & (
                    status
                    == "BEYOND_AVAILABLE_MARKET_HISTORY"
                )
            ).alias(
                f"research_pending_horizon_{horizon}d"
            ),

            count_if(
                F.col("is_research_period")
                & (
                    status
                    == "MISSING_TARGET_STOCK_PRICE"
                )
            ).alias(
                f"research_missing_target_{horizon}d"
            )
        ])

    stats = result.agg(
        *metrics
    ).first().asDict()

    report["stock_returns"] = stats

    if stats["output_rows"] != EXPECTED_STOCK_ROWS:

        raise RuntimeError(
            "Gold stock return row reconciliation failed"
        )

    if stats["unique_tickers"] != EXPECTED_TICKERS:

        raise RuntimeError(
            "Gold ticker reconciliation failed"
        )

    if (
        stats["research_period_rows"]
        != EXPECTED_RESEARCH_ROWS
    ):

        raise RuntimeError(
            "Gold research period count mismatch"
        )

    for horizon in HORIZONS:

        error_fields = [

            f"impossible_negative_returns_{horizon}d",

            f"missing_target_errors_{horizon}d",

            f"invalid_target_dates_{horizon}d",

            f"abnormal_return_errors_{horizon}d",

            f"return_status_errors_{horizon}d",

            f"spy_self_comparison_errors_{horizon}d"
        ]

        for field in error_fields:

            if stats[field] > 0:

                raise RuntimeError(
                    f"Return validation failed: "
                    f"{field}={stats[field]}"
                )

        available = stats[
            f"research_abnormal_returns_{horizon}d"
        ]

        report["return_coverage"][
            f"{horizon}_trading_sessions"
        ] = {

            "research_period_records": (
                EXPECTED_RESEARCH_ROWS
            ),

            "available_abnormal_returns": (
                available
            ),

            "unavailable_abnormal_returns": (
                EXPECTED_RESEARCH_ROWS
                - available
            ),

            "coverage_percent": percentage(

                available,

                EXPECTED_RESEARCH_ROWS
            ),

            "pending_future_horizon": stats[
                f"research_pending_horizon_{horizon}d"
            ],

            "missing_target_stock_price": stats[
                f"research_missing_target_{horizon}d"
            ]
        }

    report["validation"][
        "gold_stock_returns"
    ] = {

        "row_reconciliation": "PASSED",

        "ticker_reconciliation": "PASSED",

        "research_period_reconciliation": "PASSED",

        "return_formula_validation": "PASSED",

        "target_date_validation": "PASSED",

        "spy_self_comparison": "PASSED"
    }

    report["datasets"][
        "stock_returns"
    ] = {

        "source_rows": EXPECTED_STOCK_ROWS,

        "output_rows": stats["output_rows"],

        "row_reconciliation": "PASSED",

        "path": uri(STOCK_OUTPUT),

        "storage": storage_stats(STOCK_OUTPUT)
    }

    log("Gold stock return validation PASSED")

    return stats


# ============================================================
# 10. CREATE YEARLY RETURN COVERAGE SUMMARY
# ============================================================

def create_coverage_summary(result):

    log("=" * 75)
    log("Creating yearly return coverage summary")

    research = result.filter(
        F.col("is_research_period")
    )

    metrics = [

        F.count("*").alias(
            "price_records"
        ),

        F.countDistinct("ticker").alias(
            "unique_tickers"
        ),

        count_if(
            F.col("market_calendar_available")
        ).alias(
            "market_calendar_matched_records"
        )
    ]

    for horizon in HORIZONS:

        metrics.extend([

            count_if(
                F.col(
                    f"stock_return_{horizon}d"
                ).isNotNull()
            ).alias(
                f"stock_returns_{horizon}d"
            ),

            count_if(
                F.col(
                    f"abnormal_return_{horizon}d"
                ).isNotNull()
            ).alias(
                f"abnormal_returns_{horizon}d"
            ),

            count_if(
                F.col(
                    f"return_status_{horizon}d"
                )
                == "MISSING_TARGET_STOCK_PRICE"
            ).alias(
                f"missing_target_{horizon}d"
            ),

            count_if(
                F.col(
                    f"return_status_{horizon}d"
                )
                == "BEYOND_AVAILABLE_MARKET_HISTORY"
            ).alias(
                f"pending_horizon_{horizon}d"
            )
        ])

    summary = research.groupBy(
        "year"
    ).agg(*metrics)

    for horizon in HORIZONS:

        summary = summary.withColumn(

            f"coverage_percent_{horizon}d",

            F.round(

                F.col(
                    f"abnormal_returns_{horizon}d"
                )

                * 100.0

                / F.col("price_records"),

                4
            )
        )

    summary = summary.persist(
        StorageLevel.MEMORY_AND_DISK
    )

    summary_total = summary.agg(

        F.sum("price_records").alias(
            "total_records"
        )

    ).first()["total_records"]

    if summary_total != EXPECTED_RESEARCH_ROWS:

        raise RuntimeError(
            "Yearly coverage summary count mismatch"
        )

    write_small_dataset(

        summary,

        SUMMARY_OUTPUT,

        "stock_return_coverage"
    )

    report["yearly_coverage"] = [

        row.asDict()

        for row in (
            summary.orderBy("year").collect()
        )
    ]

    summary.unpersist()


# ============================================================
# 11. VALIDATE SELECTED SECURITY RETURNS
# ============================================================

def create_sample_validation(result):

    log("=" * 75)
    log("Generating sample security return records")

    sample_columns = [

        "ticker",
        "trade_date",
        "close",
        "market_session_id",

        *[
            f"target_date_{h}d"
            for h in HORIZONS
        ],

        *[
            f"future_close_{h}d"
            for h in HORIZONS
        ],

        *[
            f"stock_return_{h}d"
            for h in HORIZONS
        ],

        *[
            f"market_return_{h}d"
            for h in HORIZONS
        ],

        *[
            f"abnormal_return_{h}d"
            for h in HORIZONS
        ]
    ]

    samples = (

        result.filter(

            F.col("ticker").isin(

                "AAPL",
                "MSFT",
                "NVDA",
                "AMZN",
                "TSLA",
                "SPY"
            )

            & (F.col("year") == 2025)

            & (
                F.col("trade_date")
                == F.lit("2025-01-02").cast("date")
            )
        )

        .select(*sample_columns)

        .orderBy("ticker")

        .collect()
    )

    report["sample_return_validation"] = [

        row.asDict()

        for row in samples
    ]

    log(
        f"Sample records generated: {len(samples)}"
    )


# ============================================================
# 12. EXECUTE COMPLETE GOLD PIPELINE
# ============================================================

try:

    log("=" * 75)
    log("TRADESIGNAL - GOLD STOCK RETURNS")
    log(f"Run ID: {RUN_ID}")
    log(f"Spark version: {spark.version}")
    log("=" * 75)

    # Step 1: Load validated Silver datasets.

    prices = load_stock_prices()

    market = load_market_prices()

    # Step 2: Build benchmark trading calendar.

    calendar = build_market_calendar(
        market
    )

    # Step 3: Align securities to market dates.

    aligned = align_stock_prices(
        prices,
        calendar
    )

    prices.unpersist()

    # Step 4: Calculate exact-session returns.

    output = calculate_stock_returns(
        aligned
    )

    # Step 5: Write Gold stock returns.

    result = write_stock_returns(
        output
    )

    aligned.unpersist()

    # Step 6: Validate persisted Gold output.

    stats = validate_stock_returns(
        result
    )

    # Step 7: Generate coverage statistics.

    create_coverage_summary(
        result
    )

    # Step 8: Generate sample records.

    create_sample_validation(
        result
    )

    # Step 9: Record methodology.

    report["methodology"] = {

        "research_start": RESEARCH_START,

        "research_end": RESEARCH_END,

        "return_horizons": HORIZONS,

        "horizon_unit": "SPY market trading sessions",

        "stock_return_formula": (
            "future_close / current_close - 1"
        ),

        "market_return_formula": (
            "future_market_close / current_market_close - 1"
        ),

        "abnormal_return_formula": (
            "stock_return - market_return"
        ),

        "volatility_method": (
            "Sample standard deviation of 20 "
            "consecutive market-session daily returns"
        ),

        "annualization_factor": 252,

        "return_unit": "decimal",

        "compression": "snappy",

        "stock_partition_column": "year",

        "benchmark": "SPY",

        "price_adjustment_status": "UNVERIFIED"
    }

    report["limitations"] = [

        "SPY observed trading dates are used as "
        "the common market calendar.",

        "SPY calendar completeness has not been "
        "independently verified against an exchange calendar.",

        "All historical price rows are preserved, "
        "including dates before SPY coverage.",

        "Returns outside the available market calendar "
        "are left null in this dataset.",

        "Missing target-date stock prices are not "
        "forward-filled or replaced with later prices.",

        "Future horizons beyond the available dataset "
        "are marked pending or unavailable.",

        "Stooq price adjustment methodology remains "
        "unverified.",

        "Calculated returns must not be described as "
        "verified total shareholder returns.",

        "Historical ticker identity and ticker reuse "
        "remain unverified.",

        "Forward returns are research outcome labels, "
        "not information available at the event date.",

        "Filing-event alignment will be implemented "
        "in the insider and institutional Gold jobs.",

        "Market-adjusted returns are simple benchmark "
        "differences, not regression-estimated abnormal returns.",

        "Annualized volatility assumes 252 market "
        "sessions per year.",

        "No external API requests were made."
    ]

    report["warnings"].append(

        "Price adjustment methodology remains unverified"
    )

    report["warnings"].append(

        "Historical security identity remains unverified"
    )

    report["warnings"].append(

        "SPY calendar completeness requires "
        "independent verification"
    )

    report["warnings"].append(

        "Some forward returns are unavailable because "
        "of missing prices or incomplete future horizons"
    )

    report["gold_storage"] = {

        "stock_returns": storage_stats(
            STOCK_OUTPUT
        ),

        "market_returns": storage_stats(
            MARKET_OUTPUT
        ),

        "trading_calendar": storage_stats(
            CALENDAR_OUTPUT
        ),

        "coverage_summary": storage_stats(
            SUMMARY_OUTPUT
        )
    }

    calendar.unpersist()
    market.unpersist()

    report["status"] = (
        "PASSED_WITH_WARNINGS"
        if report["warnings"]
        else "PASSED"
    )

    job.commit()

    save_report()

    log("=" * 75)
    log("GOLD STOCK RETURNS PROCESSING COMPLETED")
    log("READY FOR GOLD INSIDER ANALYTICS")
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
