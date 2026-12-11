
import boto3
import json
import os
import urllib.request
import xml.etree.ElementTree as ET
import datetime
import re
import time

s3 = boto3.client("s3")
ddb = boto3.client("dynamodb")
sns = boto3.client("sns")

BUCKET = os.environ["BUCKET"]

def fetch(url):

    if not url.startswith((
        "https://www.sec.gov/",
        "https://data.sec.gov/submissions/"
    )):
        raise ValueError("Unexpected SEC URL")

    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": os.environ["SEC_USER_AGENT"],
            "Accept-Encoding": "identity"
        }
    )

    time.sleep(0.25)

    with urllib.request.urlopen(request, timeout=30) as r:
        return r.read()

def save_json(key, data):
    s3.put_object(
        Bucket=BUCKET,
        Key=key,
        Body=json.dumps(data, indent=2).encode(),
        ContentType="application/json"
    )

def text(node, path):
    value = node.findtext(path)
    return value.strip() if value else None

def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None

def strip_namespaces(root):
    for node in root.iter():
        node.tag = node.tag.split("}")[-1]
    return root


import urllib.parse
import math

LOOKUP_KEY = (
    "gold/realtime/historical_insider_lookup.json"
)

HISTORICAL_CACHE = None
CACHE_TIME = 0

def get_historical(ticker):

    global HISTORICAL_CACHE, CACHE_TIME

    try:
        if (
            HISTORICAL_CACHE is None
            or time.time() - CACHE_TIME > 3600
        ):
            response = s3.get_object(
                Bucket=BUCKET,
                Key=LOOKUP_KEY
            )

            HISTORICAL_CACHE = json.loads(
                response["Body"].read()
            )

            CACHE_TIME = time.time()

        return HISTORICAL_CACHE.get(ticker, {})

    except Exception as e:
        print("Historical lookup unavailable:",
              type(e).__name__)
        return {}

def get_quote(ticker):

    try:
        url = (
            "https://finnhub.io/api/v1/quote?"
            + urllib.parse.urlencode({
                "symbol": ticker
            })
        )

        request = urllib.request.Request(
            url,
            headers={
                "X-Finnhub-Token":
                    os.environ["FINNHUB_API_KEY"]
            }
        )

        with urllib.request.urlopen(
            request, timeout=8
        ) as response:
            data = json.load(response)

        price = float(data.get("c", 0))
        timestamp = int(data.get("t", 0))

        if (
            not math.isfinite(price)
            or price <= 0
            or timestamp <= 0
        ):
            return {"status": "UNAVAILABLE"}

        return {
            "status": "AVAILABLE",
            "price": price,
            "daily_change_pct": data.get("dp"),
            "quote_timestamp_utc":
                datetime.datetime.fromtimestamp(
                    timestamp,
                    tz=datetime.timezone.utc
                ).isoformat(),
            "provider": "Finnhub",
            "currency": "USD"
        }

    except Exception as e:
        print("Quote unavailable:", type(e).__name__)
        return {"status": "UNAVAILABLE"}

def format_number(value, currency=False):

    try:
        value = float(value)

        if not math.isfinite(value):
            return "Unavailable"

        return (
            f"${value:,.2f}"
            if currency
            else f"{value:,.2f}"
        )

    except (ValueError, TypeError):
        return "Unavailable"

def build_alert(result, signals, quote, history, demo=False):

    ticker = result["ticker"]

    lines = [
        "TRADESIGNAL - SEC INSIDER ALERT",
        "=" * 48
    ]

    if demo:
        lines.extend([
            "DEMONSTRATION ONLY",
            "Transaction details are simulated."
        ])

    lines.extend([
        "",
        "COMPANY INFORMATION",
        f"Company: {result.get('issuer_name') or ticker}",
        f"Ticker: {ticker}",
        f"SEC Form: {result.get('form')}",
        f"Accession: {result.get('accession')}",
        "Filing feed timestamp: "
            + str(result.get("updated"))
    ])

    for owner in result.get("reporting_owners", []):
        lines.append("Insider: " + owner_description(owner))

    lines.extend([
        "",
        "LATEST AVAILABLE STOCK PRICE"
    ])

    if quote.get("status") == "AVAILABLE":
        lines.extend([
            "Price: " + format_number(
                quote.get("price"), True
            ),
            "Daily change: " + format_number(
                quote.get("daily_change_pct")
            ) + "%",
            "Quote timestamp: "
                + str(quote.get("quote_timestamp_utc")),
            "Source: Finnhub"
        ])
    else:
        lines.append("Stock quote unavailable.")

    lines.extend([
        "",
        "INSIDER TRANSACTIONS",
        f"Reported records: {len(signals)}"
    ])

    for i, tx in enumerate(signals[:20], 1):

        direction = (
            "PURCHASE"
            if tx["transaction_code"] == "P"
            else "SALE"
        )

        ownership = {
            "D": "Direct",
            "I": "Indirect"
        }.get(tx.get("ownership"), "Not specified")

        lines.extend([
            "",
            f"{i}. {direction}",
            "Date: " + str(tx.get("transaction_date")),
            "Shares: " + format_number(tx.get("shares")),
            "Price: " + format_number(tx.get("price"), True),
            "Value: " + format_number(
                tx.get("transaction_value"), True
            ),
            "Ownership: " + ownership
        ])

        if tx.get("ownership_description"):
            lines.append(
                "Ownership details: "
                + tx["ownership_description"]
            )

    if len(signals) > 20:
        lines.append(
            "Additional records available in SEC filing."
        )

    lines.extend(["", "TRANSACTION SUMMARY"])

    for direction in ("P", "S"):

        matching = [
            tx for tx in signals
            if tx["transaction_code"] == direction
        ]

        if not matching:
            continue

        label = "Purchase" if direction == "P" else "Sale"

        shares_complete = all(
            tx.get("shares") is not None
            for tx in matching
        )

        values_complete = all(
            tx.get("transaction_value") is not None
            for tx in matching
        )

        total_shares = sum(
            tx.get("shares") or 0 for tx in matching
        )

        total_value = sum(
            tx.get("transaction_value") or 0
            for tx in matching
        )

        lines.extend([
            label + " records: " + str(len(matching)),
            "Total reported shares: "
                + (
                    format_number(total_shares)
                    if shares_complete else "Incomplete"
                ),
            "Total reported value: "
                + (
                    format_number(total_value, True)
                    if values_complete else "Incomplete"
                )
        ])

        if (
            shares_complete
            and values_complete
            and total_shares > 0
        ):
            lines.append(
                "Weighted average price: $"
                + f"{total_value / total_shares:,.4f}"
            )

    plan_notes = list(dict.fromkeys(
        note
        for tx in signals
        for note in tx.get("trading_plan_footnotes", [])
    ))

    if plan_notes:
        import re

        dates = sorted(set(
            date
            for note in plan_notes
            for date in re.findall(
                r"(?:January|February|March|April|May|June|"
                r"July|August|September|October|November|"
                r"December)\\s+\\d{1,2},\\s+\\d{4}",
                note
            )
        ))

        lines.append(
            "Trading plan: Rule 10b5-1 referenced"
        )

        if dates:
            lines.append(
                "Plan-related dates: " + ", ".join(dates)
            )

    lines.extend([
        "",
        "HISTORICAL MARKET-ADJUSTED RETURNS"
    ])

    for direction in sorted({
        tx["transaction_code"] for tx in signals
    }):

        label = (
            "PURCHASE" if direction == "P" else "SALE"
        )

        stats = history.get(direction, {})

        lines.extend(["", "Historical " + label + " activity"])

        if not stats:
            lines.append("Historical data unavailable.")
            continue

        lines.append(
            "Historical transaction records: "
            + str(stats.get("total_events", 0))
        )

        for horizon in (1, 7, 30, 90):

            avg = stats.get(f"avg_{horizon}d_pct")
            n = stats.get(f"observations_{horizon}d", 0)

            value = (
                f"{avg:+.2f}%"
                if avg is not None and math.isfinite(avg)
                else "Unavailable"
            )

            lines.append(
                f"{horizon:>2} trading days: "
                f"{value} (n={n:,})"
            )

    lines.extend([
        "",
        "ORIGINAL SEC FILING",
        str(result.get("filing_url", "Unavailable")),
        "",
        "NOTES",
        "Ownership details describe reported holdings,",
        "not necessarily the reason for the sale.",
        "Totals are reported transaction-row sums.",
        "Returns are relative to SPY, measured from the",
        "next market session close after filing.",
        "Historical identity and price adjustments remain",
        "unverified; anomalies may affect averages.",
        "Historical results are not predictions.",
        "",
        "TradeSignal | SEC and Market Data Analytics"
    ])

    return "\n".join(lines)

def enrich_and_notify(result, signals):

    ticker = result["ticker"]

    quote = get_quote(ticker)
    history = get_historical(ticker)

    result["market_quote"] = quote
    result["historical_insider_statistics"] = history
    result["historical_examples"] = get_historical_examples(ticker)

    message = build_alert(
        result, signals, quote, history
    )


    if result.get("replay_id"):
        message = (
            "REPLAY DEMONSTRATION - REAL SEC FILING\n"
            "Previously published filing, not a new disclosure.\n\n"
            + message
        )

    response = sns.publish(
        TopicArn=os.environ["SNS_TOPIC"],
        Subject=(
            f"TradeSignal REPLAY: {ticker} SEC Alert"
            if result.get("replay_id")
            else f"TradeSignal SEC Alert: {ticker}"
        ),
        Message=message
    )

    result["notification"] = {
        "status": "PUBLISHED",
        "message_id": response["MessageId"]
    }

def demo_notification():

    ticker = "AAPL"

    result = {
        "ticker": ticker,
        "issuer_name": "Apple Inc.",
        "form": "4 (DEMO)",
        "accession": "DEMO-NOT-A-REAL-FILING",
        "updated": datetime.datetime.now(
            datetime.timezone.utc
        ).isoformat(),
        "filing_url":
            "https://www.sec.gov/edgar/search/"
    }

    signals = [{
        "transaction_date": "SIMULATED",
        "transaction_code": "P",
        "shares": 1000,
        "price": 345.87,
        "transaction_value": 345870
    }]

    quote = get_quote(ticker)
    history = get_historical(ticker)

    message = build_alert(
        result, signals, quote, history,
        demo=True
    )

    response = sns.publish(
        TopicArn=os.environ["SNS_TOPIC"],
        Subject="TradeSignal DEMO: Enriched AAPL Alert",
        Message=message
    )

    return {
        "status": "DEMO_SENT",
        "quote_status": quote.get("status"),
        "historical_purchase_available": "P" in history,
        "historical_sale_available": "S" in history,
        "sns_message_id": response["MessageId"]
    }



EXAMPLES_CACHE = None
EXAMPLES_CACHE_TIME = 0

def get_historical_examples(ticker):
    global EXAMPLES_CACHE, EXAMPLES_CACHE_TIME

    try:
        if (
            EXAMPLES_CACHE is None
            or time.time() - EXAMPLES_CACHE_TIME > 3600
        ):
            response = s3.get_object(
                Bucket=BUCKET,
                Key="gold/realtime/historical_examples_lookup.json"
            )

            EXAMPLES_CACHE = json.loads(
                response["Body"].read()
            )
            EXAMPLES_CACHE_TIME = time.time()

        return EXAMPLES_CACHE.get(ticker, {})

    except Exception as e:
        print("Examples unavailable:", type(e).__name__)
        return {}


def extract_ownership_details(root):
    owners = []

    for owner in root.findall("reportingOwner"):
        relationship = "reportingOwnerRelationship/"

        owners.append({
            "name": text(
                owner, "reportingOwnerId/rptOwnerName"
            ),
            "cik": text(
                owner, "reportingOwnerId/rptOwnerCik"
            ),
            "officer_title": text(
                owner, relationship + "officerTitle"
            ),
            "is_director": text(
                owner, relationship + "isDirector"
            ),
            "is_officer": text(
                owner, relationship + "isOfficer"
            ),
            "is_ten_percent_owner": text(
                owner, relationship + "isTenPercentOwner"
            )
        })

    footnotes = {
        node.attrib.get("id"): " ".join(node.itertext())
        for node in root.findall(".//footnote")
        if node.attrib.get("id")
    }

    return owners, footnotes


def transaction_details(tx, footnotes, document, row):
    ids = [
        node.attrib.get("id")
        for node in tx.findall(".//footnoteId")
    ]

    notes = [
        footnotes[i]
        for i in dict.fromkeys(ids)
        if i in footnotes
    ]

    plan_notes = [
        note for note in notes
        if "10b5-1" in note.lower()
    ]

    return {
        "source_document": document,
        "source_row": row,
        "security_title": text(
            tx, "securityTitle/value"
        ),
        "ownership": text(
            tx,
            "ownershipNature/directOrIndirectOwnership/value"
        ),
        "ownership_description": text(
            tx,
            "ownershipNature/natureOfOwnership/value"
        ),
        "shares_after": number(text(
            tx,
            "postTransactionAmounts/"
            "sharesOwnedFollowingTransaction/value"
        )),
        "footnote_ids": ids,
        "footnotes": notes,
        "trading_plan_footnotes": plan_notes
    }


def owner_description(owner):
    roles = []

    if owner.get("officer_title"):
        roles.append(owner["officer_title"])
    elif str(owner.get("is_officer")).lower() in ("1", "true"):
        roles.append("Officer")

    if str(owner.get("is_director")).lower() in ("1", "true"):
        roles.append("Director")

    if str(owner.get("is_ten_percent_owner")).lower() in ("1", "true"):
        roles.append("10% Owner")

    return (
        str(owner.get("name") or "Unavailable")
        + " | "
        + (", ".join(roles) or "Role not specified")
    )


def additional_alert_details(result, signals):
    lines = [
        "",
        "REPORTING OWNERS AND OWNERSHIP",
        "=" * 48
    ]

    owners = result.get("reporting_owners", [])

    if not owners:
        lines.append("Reporting owner details unavailable.")

    for owner in owners:
        lines.append(owner_description(owner))

    for i, tx in enumerate(signals[:20], 1):
        ownership = {
            "D": "Direct",
            "I": "Indirect"
        }.get(tx.get("ownership"), "Unavailable")

        lines.extend([
            "",
            f"Transaction {i}",
            "Security: " + str(
                tx.get("security_title") or "Unavailable"
            ),
            "Ownership: " + ownership,
            "Ownership description: " + str(
                tx.get("ownership_description") or "Not specified"
            ),
            "Shares following transaction: "
                + format_number(tx.get("shares_after")),
            "Reported price: "
                + format_number(tx.get("price"), True)
        ])

    lines.extend([
        "",
        "REPORTED TRANSACTION TOTALS"
    ])

    for direction in ("P", "S"):
        matching = [
            tx for tx in signals
            if tx.get("transaction_code") == direction
        ]

        if not matching:
            continue

        shares = [
            tx["shares"] for tx in matching
            if tx.get("shares") is not None
        ]

        values = [
            tx["transaction_value"] for tx in matching
            if tx.get("transaction_value") is not None
        ]

        label = "Purchase" if direction == "P" else "Sale"

        lines.extend([
            label + " records: " + str(len(matching)),
            "Reported shares: "
                + (
                    format_number(sum(shares))
                    if len(shares) == len(matching)
                    else "Incomplete"
                ),
            "Calculated reported value: "
                + (
                    format_number(sum(values), True)
                    if len(values) == len(matching)
                    else "Incomplete"
                )
        ])

    lines.append(
        "Totals are reported row sums, not necessarily "
        "unique beneficial ownership changes."
    )

    plan_notes = list(dict.fromkeys(
        note
        for tx in signals
        for note in tx.get("trading_plan_footnotes", [])
    ))

    lines.extend(["", "RULE 10b5-1 TRADING PLAN"])

    if plan_notes:
        lines.append("Trading plan referenced in filing footnotes.")
        lines.extend(plan_notes)
    else:
        lines.append(
            "No trading plan reference detected in matching "
            "transaction footnotes. This does not establish "
            "that no trading plan exists."
        )

    lines.extend(["", "OTHER RELEVANT SEC FOOTNOTES"])

    notes = list(dict.fromkeys(
        note
        for tx in signals
        for note in tx.get("footnotes", [])
        if note not in plan_notes
    ))

    lines.extend(notes[:20] or ["None extracted."])

    lines.extend([
        "",
        "HISTORICAL EXAMPLES",
        "=" * 48,
        "Most recent distinct eligible filings with",
        "all four return horizons available.",
        "Baseline: next observed market session close",
        "after the SEC filing date.",
        "Closing prices are not insider execution prices.",
        "Market-adjusted return = stock return minus SPY return."
    ])

    examples = result.get("historical_examples", {})

    for direction in sorted({
        tx["transaction_code"] for tx in signals
    }):
        label = "PURCHASE" if direction == "P" else "SALE"

        lines.extend(["", "Historical " + label + " examples"])

        records = examples.get(direction, [])

        if not records:
            lines.append("No complete historical examples available.")
            continue

        for i, record in enumerate(records[:3], 1):
            lines.extend([
                "",
                f"Example {i}",
                "Transaction date: "
                    + str(record.get("transaction_date")),
                "Filing date: "
                    + str(record.get("filing_date")),
                "Reported transaction value: "
                    + format_number(
                        record.get("transaction_value"), True
                    ),
                "Baseline date: "
                    + str(record.get("baseline_date")),
                "Baseline close: "
                    + format_number(
                        record.get("baseline_close"), True
                    )
            ])

            for horizon in (1, 7, 30, 90):
                date = record.get(f"target_date_{horizon}d")
                price = record.get(f"future_close_{horizon}d")
                abnormal = record.get(f"abnormal_{horizon}d_pct")

                lines.append(
                    f"{horizon} trading days | {date} | "
                    + format_number(price, True)
                    + " | Market-adjusted: "
                    + format_number(abnormal)
                    + " percentage points"
                )

            lines.append(
                "SEC accession: "
                + str(record.get("accession"))
            )

    return "\n".join(lines)




from decimal import Decimal
from collections import defaultdict

INSTITUTIONAL_CACHE = None
INSTITUTIONAL_CACHE_TIME = 0


def institutional_lookup():

    global INSTITUTIONAL_CACHE
    global INSTITUTIONAL_CACHE_TIME

    if (
        INSTITUTIONAL_CACHE is None
        or time.time() - INSTITUTIONAL_CACHE_TIME > 3600
    ):
        response = s3.get_object(
            Bucket=BUCKET,
            Key="gold/realtime/institutional_watchlist_lookup.json"
        )

        INSTITUTIONAL_CACHE = json.loads(
            response["Body"].read()
        )

        INSTITUTIONAL_CACHE_TIME = time.time()

    return INSTITUTIONAL_CACHE


def enabled_watchlist():

    symbols = set()

    for page in ddb.get_paginator("scan").paginate(
        TableName=os.environ["WATCHLIST_TABLE"]
    ):
        for item in page.get("Items", []):
            if item.get("enabled", {}).get("BOOL"):
                symbols.add(item["ticker"]["S"].upper())

    return symbols


def previous_quarter(report_date):

    date = datetime.date.fromisoformat(report_date)

    if (date.month, date.day) not in (
        (3, 31), (6, 30), (9, 30), (12, 31)
    ):
        raise ValueError("Invalid reporting quarter")

    first_month = date.month - 2

    return (
        datetime.date(date.year, first_month, 1)
        - datetime.timedelta(days=1)
    ).isoformat()


def extract_13f(filing_url, mapping, raw_prefix=None):

    base = filing_url.rsplit("/", 1)[0] + "/"

    directory = json.loads(
        fetch(base + "index.json")
    )

    metadata = {}
    positions = defaultdict(Decimal)
    rows = 0
    tables = 0

    for item in directory["directory"]["item"]:

        name = item["name"]

        if not name.lower().endswith(".xml"):
            continue

        if name.lower().startswith("filingsummary"):
            continue

        time.sleep(0.25)
        raw = fetch(base + name)

        if raw_prefix:
            s3.put_object(
                Bucket=BUCKET,
                Key=raw_prefix + name,
                Body=raw,
                ContentType="application/xml"
            )

        try:
            root = strip_namespaces(
                ET.fromstring(raw)
            )
        except ET.ParseError:
            continue

        if root.tag == "edgarSubmission":

            period = text(root, ".//periodOfReport")

            if period:
                try:
                    period = datetime.datetime.strptime(
                        period, "%m-%d-%Y"
                    ).date().isoformat()
                except ValueError:
                    period = datetime.date.fromisoformat(
                        period
                    ).isoformat()

            metadata = {
                "manager_name": text(
                    root, ".//filingManager/name"
                ),
                "manager_cik": str(
                    text(root, ".//credentials/cik") or ""
                ).zfill(10),
                "report_date": period,
                "report_type": text(
                    root, ".//reportType"
                ),
                "confidential_omitted": text(
                    root, ".//isConfidentialOmitted"
                ),
                "expected_rows": text(
                    root, ".//tableEntryTotal"
                )
            }

        elif root.tag == "informationTable":

            tables += 1

            for row in root.findall(".//infoTable"):

                rows += 1

                cusip = str(
                    text(row, "cusip") or ""
                ).upper()

                if cusip not in mapping:
                    continue

                if text(row, "putCall"):
                    continue

                if text(
                    row,
                    "shrsOrPrnAmt/sshPrnamtType"
                ) != "SH":
                    continue

                shares = Decimal(
                    text(row, "shrsOrPrnAmt/sshPrnamt")
                )

                if not shares.is_finite() or shares < 0:
                    raise ValueError("Invalid share count")

                positions[cusip] += shares

    eligible = (
        tables > 0
        and bool(metadata.get("manager_name"))
        and metadata.get("manager_cik") != "0000000000"
        and bool(metadata.get("report_date"))
        and metadata.get("report_type") == "13F HOLDINGS REPORT"
        and str(
            metadata.get("confidential_omitted")
        ).lower() in ("false", "0")
        and metadata.get("expected_rows") is not None
        and int(metadata["expected_rows"]) == rows
    )

    return {
        "metadata": metadata,
        "eligible": eligible,
        "holding_rows": rows,
        "positions": {
            k: str(v) for k, v in positions.items()
        }
    }


def find_quarter_filings(cik, quarters):

    time.sleep(0.25)

    data = json.loads(
        fetch(
            "https://data.sec.gov/submissions/"
            f"CIK{cik}.json"
        )
    )

    recent = data["filings"]["recent"]
    matches = defaultdict(list)

    for i, form in enumerate(recent["form"]):

        if form not in ("13F-HR", "13F-HR/A"):
            continue

        quarter = recent["reportDate"][i]

        if quarter not in quarters:
            continue

        accession = recent["accessionNumber"][i]
        folder = accession.replace("-", "")

        matches[quarter].append({
            "accession": accession,
            "form": form,
            "report_date": quarter,
            "filing_url": (
                "https://www.sec.gov/Archives/edgar/data/"
                f"{int(cik)}/{folder}/{accession}-index.htm"
            )
        })

    return matches


def process_institutional(message):

    accession = message["accession"]
    replay_id = message.get("replay_id")

    if replay_id and not re.fullmatch(
        r"[a-f0-9]{32}", replay_id
    ):
        raise ValueError("Invalid replay ID")

    output_key = (
        f"silver/realtime/replays/{replay_id}/{accession}.json"
        if replay_id else
        f"silver/realtime/filings/{accession}.json"
    )

    raw_prefix = (
        f"bronze/realtime/replays/{replay_id}/{accession}/"
        if replay_id else
        f"bronze/realtime/{accession}/"
    )

    try:
        s3.head_object(
            Bucket=BUCKET,
            Key=output_key
        )
        return "ALREADY_PROCESSED"

    except s3.exceptions.ClientError as e:
        if e.response["Error"]["Code"] not in (
            "404", "NoSuchKey", "NotFound"
        ):
            raise

    result = {
        **message,
        "processed_at": datetime.datetime.now(
            datetime.timezone.utc
        ).isoformat(),
        "transactions": [],
        "institutional_holdings": [],
        "institutional_changes": [],
        "ticker": None,
        "watchlist_match": False,
        "parse_status": "PARSED",
        "comparison_status": "NOT_AVAILABLE"
    }

    if message["form"] != "13F-HR":
        result["comparison_status"] = "AMENDMENT_EXCLUDED"
        save_json(output_key, result)
        return "AMENDMENT_EXCLUDED"

    lookup = institutional_lookup()
    watchlist = enabled_watchlist()

    mapping = {
        cusip: ticker
        for cusip, ticker
        in lookup["cusip_to_ticker"].items()
        if ticker in watchlist
    }

    current = extract_13f(
        message["filing_url"],
        mapping,
        raw_prefix
    )

    result["current_filing"] = current

    result["institutional_holdings"] = [
        {
            "cusip": cusip,
            "ticker": mapping[cusip],
            "shares": shares
        }
        for cusip, shares in current["positions"].items()
    ]

    if not current["eligible"]:
        result["comparison_status"] = "CURRENT_FILING_INELIGIBLE"
        save_json(output_key, result)
        return "CURRENT_FILING_INELIGIBLE"

    metadata = current["metadata"]
    cik = metadata["manager_cik"]
    quarter = metadata["report_date"]
    prior = previous_quarter(quarter)

    matches = find_quarter_filings(
        cik, {quarter, prior}
    )

    current_matches = matches.get(quarter, [])
    previous_matches = matches.get(prior, [])

    if (
        len(current_matches) != 1
        or current_matches[0]["accession"] != accession
        or current_matches[0]["form"] != "13F-HR"
        or len(previous_matches) != 1
        or previous_matches[0]["form"] != "13F-HR"
    ):
        result["comparison_status"] = (
            "MISSING_OR_AMBIGUOUS_QUARTER_FILINGS"
        )
        save_json(output_key, result)
        return result["comparison_status"]

    previous = extract_13f(
        previous_matches[0]["filing_url"],
        mapping,
        raw_prefix + "previous/"
    )

    result["previous_filing"] = previous
    result["previous_accession"] = (
        previous_matches[0]["accession"]
    )

    if (
        not previous["eligible"]
        or previous["metadata"]["manager_cik"] != cik
        or previous["metadata"]["report_date"] != prior
    ):
        result["comparison_status"] = "PRIOR_FILING_INELIGIBLE"
        save_json(output_key, result)
        return "PRIOR_FILING_INELIGIBLE"

    historical = lookup["positions"].get(
        cik, {}
    ).get(prior, {})

    for cusip, ticker in sorted(mapping.items()):

        old = Decimal(
            previous["positions"].get(cusip, "0")
        )

        new = Decimal(
            current["positions"].get(cusip, "0")
        )

        if old == 0 and new == 0:
            continue

        if old == 0:
            classification = "NEW"
        elif new == 0:
            classification = "EXITED"
        elif new > old:
            classification = "INCREASED"
        elif new < old:
            classification = "REDUCED"
        else:
            classification = "UNCHANGED"

        change = new - old

        pct = (
            change / old * 100
            if old > 0 else None
        )

        gold = historical.get(cusip)

        gold_validation = (
            "NO_GOLD_POSITION"
            if gold is None
            else "MATCH"
            if Decimal(gold["shares"]) == old
            else "MISMATCH"
        )

        result["institutional_changes"].append({
            "ticker": ticker,
            "cusip": cusip,
            "previous_shares": str(old),
            "current_shares": str(new),
            "share_change": str(change),
            "percentage_change": (
                str(round(pct, 4))
                if pct is not None else None
            ),
            "classification": classification,
            "gold_validation": gold_validation,
            "identity_status": "PROVISIONAL",
            "corporate_action_adjusted": False
        })

    result["comparison_status"] = "COMPARED_REPORTED_SHARES"

    changes = result["institutional_changes"]

    result["watchlist_match"] = bool(changes)

    alerts = [
        row for row in changes
        if replay_id
        or row["classification"] != "UNCHANGED"
    ]

    if alerts:

        lines = [
            "TRADESIGNAL - INSTITUTIONAL HOLDINGS ALERT",
            "=" * 48,
            ""
        ]

        if replay_id:
            lines.extend([
                "REPLAY - PREVIOUSLY PUBLISHED SEC FILING",
                ""
            ])

        lines.extend([
            "Institution: " + metadata["manager_name"],
            "Manager CIK: " + cik,
            "SEC Form: 13F-HR",
            "Previous quarter: " + prior,
            "Current quarter: " + quarter,
            "Filing timestamp: " + str(message.get("updated"))
        ])

        for row in alerts:

            ticker = row["ticker"]
            quote = get_quote(ticker)

            row["market_quote"] = quote

            lines.extend([
                "",
                "Company ticker: " + ticker,
                "Classification: " + row["classification"],
                "Previous shares: "
                    + format_number(row["previous_shares"]),
                "Current shares: "
                    + format_number(row["current_shares"]),
                "Share change: "
                    + format_number(row["share_change"]),
                "Percentage change: "
                    + (
                        format_number(row["percentage_change"]) + "%"
                        if row["percentage_change"] is not None
                        else "N/A"
                    )
            ])

            if quote.get("status") == "AVAILABLE":
                lines.extend([
                    "Latest stock price: "
                        + format_number(quote["price"], True),
                    "Quote timestamp: "
                        + quote["quote_timestamp_utc"]
                ])

        lines.extend([
            "",
            "ORIGINAL SEC FILING",
            message["filing_url"],
            "",
            "Notes:",
            "Changes represent reported quarterly positions.",
            "They are not confirmed individual trades.",
            "NEW/EXITED refer to reported positions only.",
            "CUSIP mappings are provisional.",
            "Corporate actions are not adjusted.",
            "Not an investment recommendation."
        ])

        response = sns.publish(
            TopicArn=os.environ["SNS_TOPIC"],
            Subject=(
                "TradeSignal REPLAY: Institutional Holdings"
                if replay_id else
                "TradeSignal: Institutional Holdings"
            ),
            Message="\n".join(lines)
        )

        result["notification"] = {
            "status": "PUBLISHED",
            "message_id": response["MessageId"]
        }

    else:
        result["notification"] = {
            "status": "NO_CHANGED_WATCHLIST_POSITIONS"
        }

    save_json(output_key, result)

    return "PROCESSED_INSTITUTIONAL"



def process(message):
    if message.get("form") in ("13F-HR", "13F-HR/A"):
        return process_institutional(message)



    accession = message["accession"]
    form = message["form"]

    replay_id = message.get("replay_id")

    if replay_id:
        if not re.fullmatch(
            r"[a-f0-9]{32}", replay_id
        ):
            raise ValueError("Invalid replay ID")

    output_key = (
        "silver/realtime/filings/"
        f"{accession}.json"
    )

    if replay_id:
        output_key = (
            "silver/realtime/replays/"
            f"{replay_id}/{accession}.json"
        )

    try:
        s3.head_object(
            Bucket=BUCKET,
            Key=output_key
        )
        return "ALREADY_PROCESSED"

    except s3.exceptions.ClientError as e:
        if e.response["Error"]["Code"] not in (
            "404", "NoSuchKey", "NotFound"
        ):
            raise

    url = message["filing_url"]

    base = url.rsplit("/", 1)[0] + "/"

    directory = json.loads(
        fetch(base + "index.json")
    )

    files = directory["directory"]["item"]

    result = {
        **message,
        "processed_at": datetime.datetime.now(
            datetime.timezone.utc
        ).isoformat(),
        "ticker": None,
        "transactions": [],
        "reporting_owners": [],
        "ownership_documents": [],
        "historical_examples": {},
        "institutional_holdings": [],
        "parse_status": "NO_SUPPORTED_XML",
        "watchlist_match": False
    }

    for item in files:

        name = item["name"]

        if not name.lower().endswith(".xml"):
            continue

        if name.lower().startswith("filingsummary"):
            continue

        raw = fetch(base + name)

        s3.put_object(
            Bucket=BUCKET,
            Key=(
                (
                    f"bronze/realtime/replays/"
                    f"{replay_id}/{accession}/{name}"
                    if replay_id else
                    f"bronze/realtime/{accession}/{name}"
                )
            ),
            Body=raw,
            ContentType="application/xml"
        )

        try:
            root = strip_namespaces(
                ET.fromstring(raw)
            )
        except ET.ParseError:
            continue

        if root.tag == "ownershipDocument":

            result["parse_status"] = "PARSED"

            result["ticker"] = text(
                root, "issuer/issuerTradingSymbol"
            )

            result["issuer_cik"] = text(
                root, "issuer/issuerCik"
            )

            result["issuer_name"] = text(
                root, "issuer/issuerName"
            )

            owners, footnotes = extract_ownership_details(root)

            for owner in owners:
                if owner not in result["reporting_owners"]:
                    result["reporting_owners"].append(owner)

            result["ownership_documents"].append(name)

            for row_number, tx in enumerate(
                root.findall(".//nonDerivativeTransaction"), 1
            ):

                shares = number(text(
                    tx,
                    "transactionAmounts/transactionShares/value"
                ))

                price = number(text(
                    tx,
                    "transactionAmounts/transactionPricePerShare/value"
                ))

                result["transactions"].append({
                    **transaction_details(
                        tx, footnotes, name, row_number
                    ),
                    "transaction_date": text(
                        tx, "transactionDate/value"
                    ),
                    "transaction_code": text(
                        tx, "transactionCoding/transactionCode"
                    ),
                    "shares": shares,
                    "price": price,
                    "transaction_value":
                        shares * price
                        if shares is not None
                        and price is not None
                        else None,
                    "acquired_disposed": text(
                        tx,
                        "transactionAmounts/"
                        "transactionAcquiredDisposedCode/value"
                    )
                })

        elif root.tag == "informationTable":

            result["parse_status"] = "PARSED"

            for holding in root.findall(".//infoTable"):

                result["institutional_holdings"].append({
                    "issuer": text(
                        holding, "nameOfIssuer"
                    ),
                    "cusip": text(
                        holding, "cusip"
                    ),
                    "reported_value": text(
                        holding, "value"
                    ),
                    "shares": text(
                        holding, "shrsOrPrnAmt/sshPrnamt"
                    ),
                    "position_type": text(
                        holding, "putCall"
                    )
                })

    if result["parse_status"] != "PARSED":
        raise RuntimeError(
            f"No supported XML found: {accession}"
        )

    ticker = result.get("ticker")

    if ticker:

        ticker = ticker.strip().upper()
        result["ticker"] = ticker

        item = ddb.get_item(
            TableName=os.environ["WATCHLIST_TABLE"],
            Key={"ticker": {"S": ticker}}
        ).get("Item", {})

        enabled = item.get(
            "enabled", {}
        ).get("BOOL", False)

        result["watchlist_match"] = enabled

        signals = [
            t for t in result["transactions"]
            if t["transaction_code"] in ("P", "S")
        ]

        if enabled and signals:
            enrich_and_notify(result, signals)

    save_json(output_key, result)

    return "PROCESSED"

def handler(event, context):

    if event.get("action") == "demo_notification":
        return demo_notification()


    failures = []

    for record in event.get("Records", []):

        try:

            message = json.loads(record["body"])
            status = process(message)

            print(json.dumps({
                "accession": message["accession"],
                "status": status
            }))

        except Exception as e:

            print("PROCESSING ERROR:", str(e))

            failures.append({
                "itemIdentifier": record["messageId"]
            })

    return {
        "batchItemFailures": failures
    }
