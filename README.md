# TradeSignal — Historical Analytics and SEC Filing Alerts

**An AWS-based financial data engineering and analytics platform using Apache Spark, SEC disclosures, historical market data and automated watchlist notifications.**

![AWS](https://img.shields.io/badge/Cloud-AWS-orange) ![Spark](https://img.shields.io/badge/Processing-Apache%20Spark-E25A1C) ![Python](https://img.shields.io/badge/Language-Python-blue) ![Storage](https://img.shields.io/badge/Storage-Parquet-green)

**Academic project:** COMP-SCI 5540 — Principles of Big Data Management, University of Missouri–Kansas City (UMKC)  
**Group 4:** Vasanth Vasa and Lohithaksh Annarapu

[Dashboard](https://tradesignal-dashboard-fyloj8oscfzsefhyne2gc9.streamlit.app/) · [SEC EDGAR](https://www.sec.gov/edgar/search/) · [Repository](https://github.com/VasanthVasa/TradeSignal)

## Table of contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Data sources and scale](#data-sources-and-scale)
- [Data lake layers](#data-lake-layers)
- [Historical analytics](#historical-analytics)
- [Near-real-time filing alerts](#near-real-time-filing-alerts)
- [Orchestration and reliability](#orchestration-and-reliability)
- [Performance benchmarks](#performance-benchmarks)
- [Athena and dashboard](#athena-and-dashboard)
- [Repository structure](#repository-structure)
- [Deployment and operation](#deployment-and-operation)
- [Security and cost management](#security-and-cost-management)
- [Validation and limitations](#validation-and-limitations)
- [Future improvements](#future-improvements)

## Overview

Public SEC filings contain information about insider purchases and sales and institutional holdings. These disclosures are distributed across multiple datasets, formats and reporting periods. Connecting them to historical stock prices requires scalable ingestion, normalization, security identity mapping and trading-calendar alignment.

TradeSignal addresses two related problems:

1. **Historical analytics:** Examine how stocks performed after public disclosures of insider transactions and institutional position changes, including performance relative to SPY.
2. **Near-real-time monitoring:** Discover newly published SEC filings every 15 minutes, filter relevant activity against a configurable watchlist, and deliver enriched email alerts. Supported insider alerts include historical outcomes for comparable activity.

The system is descriptive, not a trading recommendation engine or a machine-learning price predictor.

## Architecture

```mermaid
flowchart TD
    SEC[SEC Forms 3/4/5 and 13F] --> B[S3 Bronze]
    ST[Stooq prices and SPY] --> B
    REF[SEC identifiers and OpenFIGI] --> B
    B --> EX[Extract and validate source files]
    EX --> P[Glue Spark: stock prices]
    EX --> I[Glue Spark: insider transactions]
    EX --> H[Glue Spark: institutional holdings]
    P --> S[S3 Silver]
    I --> S
    H --> S
    S --> R[Reference mapping]
    R --> G[Glue: returns and master analytics]
    G --> GOLD[S3 Gold Parquet and lookup JSON]
    S --> CAT[Glue Data Catalog]
    GOLD --> CAT
    CAT --> A[Athena SQL]
    GOLD --> A
    A --> J[Exported JSON snapshot]
    J --> UI[Streamlit dashboard]
    EB[EventBridge: every 15 minutes] --> D[Discovery Lambda]
    FEED[SEC EDGAR Atom feed] --> D
    D --> Q[SQS filing queue]
    Q --> L[Processor Lambda]
    Q --> DLQ[Dead-letter queue]
    GOLD --> L
    W[DynamoDB watchlist] --> L
    F[Finnhub quote API] --> L
    L --> RT[S3 raw XML and processed JSON]
    L --> SNS[SNS topic]
    SNS --> EMAIL[Email subscribers]
    D --> CW[CloudWatch logs]
    L --> CW
```

The historical workflow uses AWS Glue for distributed processing and Step Functions for orchestration. The monitoring workflow uses serverless functions and a queue, independently of the historical batch pipeline. Glue crawlers register metadata; Athena reads the actual S3 datasets rather than storing a separate copy of the data.

### Technology stack

| Component | Technology | Responsibility |
|---|---|---|
| Object storage | Amazon S3 | Raw, cleaned, analytical and operational data |
| Distributed ETL | AWS Glue 5.0, PySpark, Spark 3.5.4 | Parsing, joins, transformations and aggregations |
| Batch orchestration | AWS Step Functions | Job dependencies and crawler refresh |
| Metadata | AWS Glue Data Catalog | Table schemas and partition metadata |
| Query engine | Amazon Athena | Serverless SQL analytics |
| Scheduling | Amazon EventBridge | Scheduled filing discovery |
| Compute | AWS Lambda, Python 3.12 | Discovery, XML parsing, enrichment |
| Messaging | Amazon SQS | Asynchronous filing processing and retries |
| Notifications | Amazon SNS | Email delivery |
| Operational state | Amazon DynamoDB | Enabled stock watchlist |
| Observability | Amazon CloudWatch | Logs and execution troubleshooting |
| Dashboard | Streamlit, Plotly | Historical analytics and benchmark visualization |
| External data | SEC EDGAR, Stooq, OpenFIGI, Finnhub | Filings, prices, identifiers and quotes |

## Data sources and scale

| Source | Coverage / description | Source rows |
|---|---|---:|
| Stock prices | Stooq daily US stocks and ETFs; source history spans 1962–2026, research focus 2006–2026 | 28,380,357 |
| SEC Forms 3, 4, 5 | Insider disclosure datasets, 2006 Q1–2026 Q3 | 37,937,561 |
| SEC Form 13F | Institutional disclosure archives, 2013–2026 | 125,937,801 |
| **Total** | **Original source rows before cleaning** | **192,255,719** |

The total counts rows across the original source tables, including filing headers, owners, holdings, signatures and footnotes. It is not a count of unique trades or companies. Reference datasets and enriched copies are excluded.

Additional project measurements:

- 137 SEC ZIP archives: 83 insider archives and 54 institutional archives.
- 1,042 extracted SEC TSV files; approximately 16.96 GiB uncompressed.
- 13,413 extracted stock price files, including six empty source files.
- 13,405 distinct cleaned stock and ETF tickers.
- 26,518,511 cleaned price rows within the 2006–2026 research window.
- 50.9 GiB total S3 bucket size observed during the December 2026 backup review (includes intermediate and derived data).

### Source references

- [SEC insider transaction datasets](https://www.sec.gov/data-research/sec-markets-data/insider-transactions-data-sets)
- [SEC Form 13F datasets](https://www.sec.gov/data-research/sec-markets-data/form-13f-data-sets)
- [SEC developer resources](https://www.sec.gov/about/developer-resources)
- [Stooq historical data](https://stooq.com/db/h/)
- [OpenFIGI API documentation](https://www.openfigi.com/api/documentation)
- [Finnhub API documentation](https://finnhub.io/docs/api)

Review provider licensing and redistribution terms before publishing source data or derived snapshots. The full data lake is not included in GitHub.

## Data lake layers

The deployed bucket is `tradesignal-data-lake-2026` in `us-east-2` (Ohio). Resource names are deployment-specific.

```text
s3://tradesignal-data-lake-2026/
├── bronze/           # Original archives, reference data, live XML
├── temp/             # Extracted source files and intermediate staging
├── silver/           # Cleaned Parquet and processed filing JSON
├── gold/             # Analytical Parquet and alert lookups
├── quarantine/       # Invalid records
├── scripts/          # ETL source scripts
├── reports/          # Validation and benchmark evidence
├── athena-results/   # SQL outputs
└── logs/             # Processing artifacts
```

### Bronze — ingestion and validation

Original SEC ZIP files, Stooq price archives and identifier mapping files are retained separately from transformed datasets. Python Shell jobs extract archives into staging prefixes and validate expected files, sizes and extraction completeness. The SEC validation passed for all 137 archives. The stock extraction job reported failure because six source files were empty; extraction completeness checks otherwise passed. This is a known warning condition, not a successful Glue job status. File size validation does not establish cryptographic integrity.

### Silver — cleaning and integration

| Dataset | Main transformations | Output rows |
|---|---|---:|
| Stock prices | Parse dates and numeric fields, normalize ticker, quarantine invalid prices, deduplicate, partition by year | 28,380,310 |
| Insider transactions | Normalize CIK/accession, join submission and owner data, classify transaction codes, derive transaction value and filing delay | 10,111,543 enriched rows |
| Institutional holdings | Join submission, cover and holdings data; normalize manager CIK and CUSIP; classify position type and reporting quarter | 124,012,468 enriched rows |
| Reference data | SEC ticker mapping, OpenFIGI candidates, price coverage and unresolved identifiers | 12 reference datasets |

Stock price reconciliation: 28,380,357 source rows minus 31 non-positive-price rows and 16 exact duplicates equals 28,380,310 cleaned rows.

Insider purchase and sale codes are `P` and `S`. Derivative and non-derivative source records are preserved separately; historical analytics applies eligibility filters. Transaction value is calculated as shares multiplied by transaction price when available.

Institutional analytics uses reported shares rather than assuming all reported monetary values have consistent units. CUSIP mapping is provisional: 141,566 valid-format distinct CUSIPs were evaluated; 19,577 had a single candidate, 331 were ambiguous and 121,658 were unmatched. A current mapping is not proof of historical security identity.

### Gold — analytics and lookup datasets

| Dataset | Rows / purpose |
|---|---|
| `stock_returns` | 28,380,310 price rows with forward-return horizons |
| `insider_analytics` | 3,278,000 eligible historical insider transaction rows |
| `institutional_quarterly_positions` | 71,617,709 aggregated quarterly positions |
| `institutional_holdings_changes` | 74,438,655 position changes |
| `institutional_return_analytics` | 74,438,655 changes, including unmapped rows |
| `insider_clusters` | 853,860 company-date observations |
| `combined_signals` | 126,097 same-session co-occurrence observations |
| `dashboard_aggregations` | 140 aggregate rows |
| `market_returns`, `trading_calendar`, `stock_return_coverage` | Benchmark, session alignment and coverage metadata |

Gold also contains precomputed JSON lookup files for alert enrichment under `gold/realtime/`.

## Historical analytics

### Return calculation

For a public filing, the historical event baseline is the next observed SPY trading session after the filing date. The system uses trading sessions rather than calendar days and computes close-to-close forward returns over 1, 7, 30 and 90 sessions.

```text
Stock return(h)  = stock_close(t+h) / stock_close(t) - 1
Market return(h) = SPY_close(t+h) / SPY_close(t) - 1
Abnormal return(h) = Stock return(h) - Market return(h)
```

Abnormal return here means a simple market-adjusted return, not a fitted market model or a risk-adjusted alpha estimate. Missing target prices and incomplete future horizons remain missing rather than being forward-filled. A filing's transaction date is not treated as its public disclosure date.

### Insider matching logic

The live insider alert uses **exact rule-based matching on ticker and transaction direction**. For example, a newly disclosed NVDA sale is matched to historical NVDA sales, not to purchases or other companies.

| Attribute | Role |
|---|---|
| `ticker` | Matching key |
| `direction` | Matching key (`P` or `S`) |
| `filing_date`, `event_date` | Disclosure and baseline session context |
| `transaction_value` | Transaction context, not a matching key |
| `abnormal_return_1d`, `7d`, `30d`, `90d` | Historical outcomes, not matching keys |

Conceptual query for the precomputed statistics:

```sql
SELECT ticker, direction, COUNT(*) AS historical_rows,
       COUNT(abnormal_return_1d) AS observations_1d,
       AVG(abnormal_return_1d) AS avg_1d,
       AVG(abnormal_return_7d) AS avg_7d,
       AVG(abnormal_return_30d) AS avg_30d,
       AVG(abnormal_return_90d) AS avg_90d
FROM tradesignal_gold.insider_analytics
WHERE ticker = 'NVDA' AND direction = 'S'
GROUP BY ticker, direction;
```

The Lambda does not execute this full query for each filing. Historical aggregates are precomputed into `gold/realtime/historical_insider_lookup.json` (29,426 ticker-direction combinations). A separate `historical_examples_lookup.json` provides up to three recent distinct historical filing examples with complete horizons where available. Counts of rows and counts of distinct filings are different measures. Return averages use available observations only.

### Institutional position changes

Quarterly positions are aggregated by manager and security, then compared across eligible consecutive reporting periods. A missing report is not automatically an exit. The change classifications are `NEW`, `INCREASED`, `REDUCED`, `UNCHANGED` and `EXITED`. Historical return analytics can be grouped by ticker and change type; the deployed institutional email does not yet include these historical return aggregates.

### Clusters and combined signals

An insider cluster is defined using at least three distinct purchase or sale filings within seven trading sessions. Combined signals examine same-session co-occurrences of insider clusters and institutional position changes in the same direction. These are descriptive associations, not evidence of coordination or causation.

## Near-real-time filing alerts

1. EventBridge rule `TradeSignal-SEC-15Min` invokes `TradeSignal-FilingDiscovery` every 15 minutes when enabled.
2. Discovery reads the SEC EDGAR current-filings Atom feed, extracts accession identifiers and supported form types, checks existing processed objects and sends candidate messages to SQS.
3. `TradeSignal-FilingProcessor` retrieves filing index and XML documents, preserves raw XML in S3, parses supported transactions or holdings and writes structured JSON.
4. The processor checks enabled entries in `TradeSignal-Watchlist`, retrieves the latest available Finnhub quote and enriches qualifying insider activity with historical lookup data.
5. `TradeSignal-Alerts` SNS delivers notifications to confirmed email subscribers.

Example watchlist: AAPL, MSFT, AMZN, NVDA, TSLA and ANET. Actual enabled symbols can change. A new filing is not necessarily a newly executed transaction; filing and reporting delays are shown separately where available.

### Alert contents

Supported insider alerts include issuer, filing reference, transaction date, direction, shares, price/value, latest available quote and historical market-adjusted return context. Institutional alerts show reported position changes when a comparable prior position is available. Future realized returns for a new event cannot be known at alert time.

### Queue configuration

| Setting | Recorded configuration |
|---|---|
| Main queue | `TradeSignal-Filings` (Standard) |
| Retention | 4 days |
| Visibility timeout | 900 seconds |
| Processor batch size | 1 |
| Maximum processor concurrency | 2 |
| Dead-letter queue | `TradeSignal-Filings-DLQ` |
| Maximum receives before redrive | 3 |
| DLQ retention | 14 days |

SQS provides at-least-once delivery, not exactly-once processing. Existing processed-object checks reduce repeated processing but do not eliminate all races or duplicate notifications. The feed scan is bounded and is not a guaranteed gap-free ingestion mechanism.

## Orchestration and reliability

`TradeSignal-Historical-Pipeline` is a Standard Step Functions state machine with the following logical stages:

```text
Select execution mode
  → Optional SEC archive extraction
  → Bronze validation
  → Parallel Silver jobs (prices, insiders, institutions)
  → Reference data mapping
  → Gold stock returns
  → Gold master analytics
  → Parallel Silver and Gold crawler refresh
  → Pipeline completion
```

The deployed state machine definition was validated and individual Glue jobs were executed. A complete end-to-end Step Functions execution was not demonstrated. Local source downloads and stock ZIP extraction are prerequisites outside the state machine.

CloudWatch logs, validation reports, quarantine outputs and the SQS DLQ support troubleshooting. The two Glue crawlers registered 31 Silver and 11 Gold tables in the recorded deployment.

## Performance benchmarks

The Spark benchmark used 26,518,511 research-window stock price rows, four G.1X workers and three repetitions per variant. Reported times are medians. The partitioning test filtered the 2025 dataset (2,433,996 rows).

| Spark experiment | Baseline (s) | Optimized (s) | Result |
|---|---:|---:|---|
| CSV vs Parquet | 11.968 | 5.086 | 57.50% faster by elapsed-time reduction |
| Unpartitioned vs year-partitioned Parquet | 1.380 | 1.697 | 22.99% slower |
| No cache vs cache | 4.794 | 4.382 | 8.59% elapsed-time reduction |
| Sort-merge vs broadcast hash join | 6.649 | 5.747 | 13.56% elapsed-time reduction |

The cache result excludes initial cache materialization (median 6.505 seconds). Join strategies were verified from physical plans; shuffle bytes were not measured. Partitioning reduced Athena scanned bytes but did not improve latency in this experiment. Small-file overhead is a possible explanation, not an isolated measured cause.

| Athena experiment | Baseline scan | Optimized scan | Scan reduction | Median latency (baseline → optimized) |
|---|---:|---:|---:|---|
| CSV vs Parquet | 1,140.10 MB | 160.15 MB | 85.95% | 1.655 → 1.201 s |
| Unpartitioned vs year-partitioned Parquet (2025) | 23.842 MB | 14.111 MB | 40.82% | 0.855 → 1.010 s |

There were 36 measured executions: 24 Spark and 12 Athena. These results describe this workload and environment, not universal performance guarantees.

## Athena and dashboard

Databases: `tradesignal_silver`, `tradesignal_gold`. Workgroup: `tradesignal-analytics` (Athena engine 3, recorded 5 GiB per-query scan limit). Query outputs are stored under `athena-results/`.

### Verify actual stored record counts

```sql
WITH counts AS (
    SELECT 'Stock prices' AS dataset, COUNT(*) AS n FROM tradesignal_silver.stock_prices
    UNION ALL SELECT 'Insider', COUNT(*) FROM tradesignal_silver.submission
    UNION ALL SELECT 'Insider', COUNT(*) FROM tradesignal_silver.reportingowner
    UNION ALL SELECT 'Insider', COUNT(*) FROM tradesignal_silver.nonderiv_trans
    UNION ALL SELECT 'Insider', COUNT(*) FROM tradesignal_silver.nonderiv_holding
    UNION ALL SELECT 'Insider', COUNT(*) FROM tradesignal_silver.deriv_trans
    UNION ALL SELECT 'Insider', COUNT(*) FROM tradesignal_silver.deriv_holding
    UNION ALL SELECT 'Insider', COUNT(*) FROM tradesignal_silver.footnotes
    UNION ALL SELECT 'Insider', COUNT(*) FROM tradesignal_silver.owner_signature
    UNION ALL SELECT 'Institutional', COUNT(*) FROM tradesignal_silver.submission_f47a4a0afec22603d8f563b20338e8b6
    UNION ALL SELECT 'Institutional', COUNT(*) FROM tradesignal_silver.coverpage
    UNION ALL SELECT 'Institutional', COUNT(*) FROM tradesignal_silver.summarypage
    UNION ALL SELECT 'Institutional', COUNT(*) FROM tradesignal_silver.othermanager
    UNION ALL SELECT 'Institutional', COUNT(*) FROM tradesignal_silver.othermanager2
    UNION ALL SELECT 'Institutional', COUNT(*) FROM tradesignal_silver.signature
    UNION ALL SELECT 'Institutional', COUNT(*) FROM tradesignal_silver.infotable
)
SELECT dataset, SUM(n) AS records FROM counts GROUP BY dataset
UNION ALL SELECT 'TOTAL', SUM(n) FROM counts;
```

Expected cleaned total from recorded validation: **192,255,672**, 47 fewer than the raw source total. This query uses actual table counts, not hardcoded totals. The generated 13F submission table suffix is specific to the recorded catalog. Check table names and scan limits before running. Raw source counts require the original validation reports or separately registered raw tables.

### Dashboard

The Streamlit application presents project overview, historical analytics, SEC monitoring snapshot, performance comparisons and pipeline lineage. It reads an exported `dashboard_data.json` snapshot rather than issuing live Athena queries. The monitoring page is not a live SEC feed. The dashboard snapshot must be regenerated to reflect new analytics.

If dashboard files are present locally, run from their directory:

```bash
python -m pip install -r requirements.txt
streamlit run streamlit_app.py
```

## Repository structure

The CloudShell export was pushed to GitHub. The expected layout is:

```text
TradeSignal/
├── README.md
├── .gitignore
├── glue/
│   ├── scripts/             # Exported ETL Python/PySpark scripts
│   └── config/              # Selected Glue job settings
├── lambda/
│   ├── TradeSignal-FilingDiscovery/
│   └── TradeSignal-FilingProcessor/
├── step-functions/          # State machine JSON
├── eventbridge/             # Rule and target configuration
├── sqs/                     # Queue attributes
├── sns/                     # Topic attributes
├── dynamodb/                # Watchlist table definition
├── catalog/
│   ├── silver/
│   └── gold/
├── athena/                  # Workgroup and saved queries, if any
└── reports/                 # Exported validation summaries
```

Dashboard files may be maintained separately. This layout is based on the export procedure, not a fresh inspection of the remote repository. The GitHub repository is a code/configuration backup, not a complete deployable infrastructure package or a copy of the 50.9 GiB S3 data lake.

## Deployment and operation

### Prerequisites

- AWS account with appropriately scoped IAM permissions, AWS CLI or CloudShell, and a configured region.
- Python and required dependencies for local tools/dashboard.
- Authorized source datasets, a Finnhub API key, and confirmed SNS email subscriptions.
- Sufficient storage and an approved AWS budget.

### Reconstructing the environment

1. Create the S3 bucket and required prefixes; upload authorized source archives and reference data.
2. Create IAM execution roles and policies for Glue, Lambda and Step Functions. Use least privilege.
3. Upload Glue scripts and recreate jobs using exported settings plus required arguments, roles and dependencies.
4. Extract and validate source archives; run Silver jobs, reference mapping, then Gold jobs in dependency order.
5. Create Glue databases and crawlers; validate Athena tables and query results.
6. Rebuild historical lookup JSON files and export dashboard data.
7. Create DynamoDB watchlist, SQS queues/redrive policy and SNS topic; confirm subscribers.
8. Deploy Lambda packages, configure environment variables securely and recreate the SQS event-source mapping.
9. Recreate Step Functions and EventBridge rule using environment-specific ARNs; keep the schedule disabled until testing is complete.
10. Validate individual jobs, a controlled filing replay, queue retries and the full workflow before enabling recurring monitoring.

These are reconstruction steps, not a one-command deployment. Exported JSON may include read-only attributes and account-specific ARNs that must be adapted before reuse. IAM policies, event-source mappings, environment variables, source data and some runtime settings require separate restoration.

### Manual filing discovery (existing deployment)

```bash
aws lambda invoke --region us-east-2 \
  --function-name TradeSignal-FilingDiscovery \
  --cli-binary-format raw-in-base64-out \
  --payload '{"limit":500}' discovery_result.json
cat discovery_result.json
```

This can enqueue filings and send actual emails. Previously processed filings and nonmatching watchlist activity may produce no notification.

### Pause and verify scheduled monitoring

```bash
aws events disable-rule --name TradeSignal-SEC-15Min --region us-east-2
aws events describe-rule --name TradeSignal-SEC-15Min --region us-east-2 \
  --query State --output text
```

Expected state: `DISABLED`. Existing queue messages may still be processed. To resume intentionally:

```bash
aws events enable-rule --name TradeSignal-SEC-15Min --region us-east-2
```

### Monitor processing logs

```bash
aws logs tail /aws/lambda/TradeSignal-FilingProcessor \
  --region us-east-2 --since 10m --follow
```

## Security and cost management

- Never commit AWS access keys, session tokens, Finnhub tokens, subscriber email addresses or `.env` files. The processor obtains `FINNHUB_API_KEY` from its environment; production deployments should consider Secrets Manager and scoped access.
- Use IAM execution roles, short-lived credentials where possible, least-privilege policies and private S3 buckets. Review exported configurations and reports before public release.
- Respect SEC fair-access guidance and external API limits. Confirm SNS subscriptions before sending alerts.
- Disable recurring EventBridge invocations when not needed. Do not rerun historical ETL solely to demonstrate an existing result.
- S3 storage, requests, data transfer, Glue processing, Athena scans and other services may incur charges. Disabling scheduling does not stop storage charges.
- Preserve authorized data separately from GitHub if a recoverable backup is required. Do not delete the AWS data lake based solely on the successful Git push.

## Validation and limitations

| Area | Recorded evidence / status |
|---|---|
| SEC archive validation | Passed; all 137 archives checked |
| Stock extraction | Six empty source files; job reported failure, other completeness checks passed |
| Silver and Gold jobs | Executed with validation reports; warning conditions retained |
| Catalog | 42 tables registered across two databases |
| Athena | Gold row counts and return formula checks verified during project testing |
| Insider alert | Controlled ANET Form 4 replay verified historical enrichment |
| Institutional alert | Controlled Berkshire Hathaway replay and a live institutional filing notification observed |
| Full historical orchestration | Definition deployed; complete state machine run not demonstrated |
| Dashboard | Snapshot-based; not continuously refreshed |

Important analytical limitations:

- Historical ticker/CUSIP identity and price adjustment status are not fully verified. Current mappings can introduce survivorship and identity bias.
- Only 1,604,959 of 3,278,000 eligible insider rows had available one-session returns in the recorded output. Missing ticker/price matches can introduce selection bias.
- Institutional changes are based on reported share counts and are not adjusted for stock splits. An increase in reported shares is not necessarily a purchase.
- An extreme positive price anomaly was identified and remains unresolved; aggregate results should not be treated as validated investment findings.
- Amendment handling is conservative and does not reconstruct every amended filing.
- Similarity matching does not include transaction magnitude, insider role, volatility, sector or macroeconomic conditions.
- Live monitoring has bounded feed coverage, possible duplicate delivery and incomplete normalization of some filing types. Institutional historical-return enrichment is not yet delivered in email.
- Historical associations do not establish causality or predict future returns.

## Future improvements

- Point-in-time security identity mapping and corporate-action-adjusted prices.
- Stronger price outlier checks and missing-data coverage reporting.
- Transaction-size and insider-role stratification for historical comparisons.
- Institutional historical-return enrichment and richer amendment reconstruction.
- Durable ingestion cursor, idempotent notification delivery and automated DLQ recovery procedures.
- Incremental historical updates, Parquet compaction and scheduled dashboard refresh.
- Infrastructure as code, automated integration tests and full Step Functions execution validation.

## Acknowledgments and disclaimer

Developed as a graduate academic data engineering project at UMKC. External data belongs to its respective providers and is subject to applicable terms. This repository documents an educational analytics system and is not financial advice. No license for redistribution of third-party datasets is implied. Project metrics are recorded implementation results and may differ from the current deployed environment.
