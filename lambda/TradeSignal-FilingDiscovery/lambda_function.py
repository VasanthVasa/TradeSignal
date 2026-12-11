
import boto3
import json
import os
import urllib.request
import urllib.parse
import xml.etree.ElementTree as ET
import re
import time

s3 = boto3.client("s3")
sqs = boto3.client("sqs")

BUCKET = os.environ["BUCKET"]

def fetch(url):
    request = urllib.request.Request(
        url,
        headers={
            "User-Agent": os.environ["SEC_USER_AGENT"],
            "Accept-Encoding": "identity"
        }
    )
    time.sleep(0.2)
    with urllib.request.urlopen(request, timeout=30) as r:
        return r.read()

def handler(event, context):

    forms = [
        "3", "3/A", "4", "4/A",
        "5", "5/A", "13F-HR", "13F-HR/A"
    ]

    queued = 0
    skipped = 0
    seen = set()

    limit = min(int(event.get("limit", 100)), 500)

    for start in range(0, limit, 100):

        url = (
            "https://www.sec.gov/cgi-bin/browse-edgar"
            "?action=getcurrent"
            "&owner=include"
            "&count=100"
            f"&start={start}"
            "&output=atom"
        )

        root = ET.fromstring(fetch(url))
        ns = {"a": "http://www.w3.org/2005/Atom"}

        entries = root.findall("a:entry", ns)

        if not entries:
            break

        for entry in entries:

            category = entry.find("a:category", ns)
            form = category.get("term", "") if category is not None else ""

            if form not in forms:
                continue

            link = entry.find("a:link", ns)

            if link is None:
                continue

            filing_url = link.get("href", "")

            match = re.search(
                r"(\d{10}-\d{2}-\d{6})",
                filing_url
            )

            if not match:
                continue

            accession = match.group(1)

            if accession in seen:
                continue

            seen.add(accession)

            key = (
                "silver/realtime/filings/"
                f"{accession}.json"
            )

            try:
                s3.head_object(Bucket=BUCKET, Key=key)
                skipped += 1
                continue
            except s3.exceptions.ClientError as e:
                if e.response["Error"]["Code"] not in (
                    "404", "NoSuchKey", "NotFound"
                ):
                    raise

            message = {
                "accession": accession,
                "form": form,
                "filing_url": filing_url,
                "title": entry.findtext("a:title", "", ns),
                "updated": entry.findtext("a:updated", "", ns)
            }

            sqs.send_message(
                QueueUrl=os.environ["QUEUE_URL"],
                MessageBody=json.dumps(message)
            )

            queued += 1

    return {
        "status": "SUCCESS",
        "queued": queued,
        "already_processed": skipped
    }
