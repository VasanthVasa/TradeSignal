import boto3
import zipfile
import os
import time
import json
import tempfile

from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from botocore.config import Config

# ============================================================
# TRADESIGNAL - HISTORICAL STOCK PRICE EXTRACTION
# ============================================================

BUCKET = "tradesignal-data-lake-2026"

SOURCE_KEY = "bronze/stock_prices/d_us_txt.zip"

DESTINATION_PREFIX = "temp/stock_prices/"

REPORT_PREFIX = "temp/validation_reports/stock_prices/"

EXPECTED_FILES = 13413

MAX_WORKERS = 16

s3 = boto3.client(
    "s3",
    config=Config(
        max_pool_connections=32,
        retries={
            "max_attempts": 5,
            "mode": "standard"
        }
    )
)

start_time = time.time()

run_id = datetime.now(timezone.utc).strftime(
    "%Y%m%dT%H%M%S%fZ"
)

print("=" * 65)
print("TRADESIGNAL STOCK PRICE EXTRACTION")
print("=" * 65)

print(f"Source: s3://{BUCKET}/{SOURCE_KEY}")
print(f"Destination: s3://{BUCKET}/{DESTINATION_PREFIX}")
print(f"Parallel workers: {MAX_WORKERS}")

# ============================================================
# STEP 1 - DOWNLOAD ZIP
# ============================================================

with tempfile.TemporaryDirectory() as temp_dir:

    local_zip = os.path.join(
        temp_dir,
        "d_us_txt.zip"
    )

    print("\nDownloading stock price ZIP from S3...")

    s3.download_file(
        BUCKET,
        SOURCE_KEY,
        local_zip
    )

    zip_size = os.path.getsize(local_zip)

    print("ZIP downloaded successfully")
    print(f"Compressed bytes: {zip_size:,}")
    print(f"Compressed MiB: {zip_size / 1024**2:.2f}")

    # ========================================================
    # STEP 2 - INSPECT ZIP CONTENTS
    # ========================================================

    with zipfile.ZipFile(local_zip, "r") as archive:

        members = [
            member
            for member in archive.infolist()
            if not member.is_dir()
            and member.filename.lower().endswith(".txt")
        ]

    total_files = len(members)

    expected_bytes = sum(
        member.file_size for member in members
    )

    print(f"\nText files discovered: {total_files:,}")
    print(f"Uncompressed bytes: {expected_bytes:,}")
    print(
        f"Uncompressed GiB: "
        f"{expected_bytes / 1024**3:.3f}"
    )

    if total_files != EXPECTED_FILES:
        raise RuntimeError(
            f"Expected {EXPECTED_FILES} files, "
            f"but found {total_files}"
        )

    # ========================================================
    # STEP 3 - BUILD DESTINATION MANIFEST
    # ========================================================

    manifest = {}

    for member in members:

        filename = member.filename.replace("\\", "/")

        parts = filename.split("/")

        if (
            filename.startswith("/")
            or ".." in parts
            or ":" in parts[0]
        ):
            raise RuntimeError(
                f"Unsafe archive path: {filename}"
            )

        destination_key = (
            DESTINATION_PREFIX + filename
        )

        if destination_key in manifest:
            raise RuntimeError(
                f"Duplicate destination: {destination_key}"
            )

        manifest[destination_key] = member.file_size

    # ========================================================
    # STEP 4 - LIST EXISTING S3 FILES
    # ========================================================

    def list_destination_files():

        objects = {}

        paginator = s3.get_paginator(
            "list_objects_v2"
        )

        for page in paginator.paginate(
            Bucket=BUCKET,
            Prefix=DESTINATION_PREFIX
        ):

            for obj in page.get("Contents", []):

                if obj["Key"].lower().endswith(".txt"):

                    objects[obj["Key"]] = obj["Size"]

        return objects

    existing_files = list_destination_files()

    print(
        f"Existing destination files: "
        f"{len(existing_files):,}"
    )

    # ========================================================
    # STEP 5 - EXTRACT AND UPLOAD
    # ========================================================

    def extract_and_upload(member):

        filename = member.filename.replace("\\", "/")

        destination_key = (
            DESTINATION_PREFIX + filename
        )

        if (
            destination_key in existing_files
            and existing_files[destination_key]
            == member.file_size
        ):
            return {
                "status": "SKIPPED",
                "file": filename,
                "bytes": member.file_size
            }

        # Separate ZIP handle for each worker.
        # Reading the complete member also checks ZIP CRC.

        with zipfile.ZipFile(local_zip, "r") as archive:

            with archive.open(member) as source:

                content = source.read()

        if len(content) != member.file_size:

            raise RuntimeError(
                f"Extracted size mismatch: {filename}"
            )

        s3.put_object(
            Bucket=BUCKET,
            Key=destination_key,
            Body=content,
            ContentType="text/plain",
            ServerSideEncryption="AES256"
        )

        return {
            "status": "SUCCESS",
            "file": filename,
            "bytes": len(content)
        }

    completed = 0
    skipped = 0
    failed = 0
    uploaded_bytes = 0

    failures = []

    print("\nStarting parallel extraction...")

    with ThreadPoolExecutor(
        max_workers=MAX_WORKERS
    ) as executor:

        futures = {
            executor.submit(
                extract_and_upload,
                member
            ): member.filename
            for member in members
        }

        for index, future in enumerate(
            as_completed(futures),
            start=1
        ):

            filename = futures[future]

            try:

                result = future.result()

                if result["status"] == "SUCCESS":

                    completed += 1
                    uploaded_bytes += result["bytes"]

                else:

                    skipped += 1

            except Exception as error:

                failed += 1

                failures.append({
                    "file": filename,
                    "error": str(error)
                })

                print(
                    f"FAILED: {filename} | {error}"
                )

            if index % 500 == 0 or index == total_files:

                print(
                    f"Progress: {index:,}/{total_files:,}"
                    f" | Completed: {completed:,}"
                    f" | Skipped: {skipped:,}"
                    f" | Failed: {failed:,}"
                )

    # ========================================================
    # STEP 6 - VALIDATE EXTRACTED FILES
    # ========================================================

    print("\nValidating extracted S3 files...")

    actual_files = list_destination_files()

    missing_files = []
    size_mismatches = []
    empty_files = []
    unexpected_files = []

    validated_files = 0
    validated_bytes = 0

    for key, expected_size in manifest.items():

        if key not in actual_files:

            missing_files.append(key)
            continue

        actual_size = actual_files[key]

        if actual_size == 0:

            empty_files.append(key)
            continue

        if actual_size != expected_size:

            size_mismatches.append({
                "file": key,
                "expected_bytes": expected_size,
                "actual_bytes": actual_size
            })

            continue

        validated_files += 1
        validated_bytes += actual_size

    for key in actual_files:

        if key not in manifest:

            unexpected_files.append(key)

    passed = (
        failed == 0
        and validated_files == total_files
        and validated_bytes == expected_bytes
        and not missing_files
        and not size_mismatches
        and not empty_files
        and not unexpected_files
    )

    elapsed = time.time() - start_time

    # ========================================================
    # STEP 7 - GENERATE VALIDATION REPORT
    # ========================================================

    summary = {
        "run_id": run_id,
        "dataset": "stock_prices",
        "status": "PASSED" if passed else "FAILED",
        "source": f"s3://{BUCKET}/{SOURCE_KEY}",
        "destination": (
            f"s3://{BUCKET}/{DESTINATION_PREFIX}"
        ),
        "expected_files": EXPECTED_FILES,
        "archive_text_files": total_files,
        "files_extracted": completed,
        "files_skipped": skipped,
        "files_failed": failed,
        "validated_files": validated_files,
        "missing_files": len(missing_files),
        "size_mismatches": len(size_mismatches),
        "empty_files": len(empty_files),
        "unexpected_files": len(unexpected_files),
        "compressed_bytes": zip_size,
        "expected_uncompressed_bytes": expected_bytes,
        "uploaded_bytes_this_run": uploaded_bytes,
        "total_validated_bytes": validated_bytes,
        "total_validated_gib": round(
            validated_bytes / 1024**3, 3
        ),
        "execution_minutes": round(
            elapsed / 60, 2
        ),
        "errors": {
            "extraction_failures": failures,
            "missing_files": missing_files,
            "size_mismatches": size_mismatches,
            "empty_files": empty_files,
            "unexpected_files": unexpected_files
        }
    }

    report_key = (
        f"{REPORT_PREFIX}{run_id}/"
        "extraction_validation_summary.json"
    )

    s3.put_object(
        Bucket=BUCKET,
        Key=report_key,
        Body=json.dumps(
            summary,
            indent=4
        ).encode("utf-8"),
        ContentType="application/json",
        ServerSideEncryption="AES256"
    )

    print("\n" + "=" * 65)
    print("TRADESIGNAL STOCK PRICE EXTRACTION SUMMARY")
    print("=" * 65)

    print(json.dumps(summary, indent=4))

    print(
        f"\nReport saved to: "
        f"s3://{BUCKET}/{report_key}"
    )

    if not passed:

        raise RuntimeError(
            "Stock price extraction validation failed. "
            "Review the validation report."
        )

    print("\nALL STOCK PRICE FILES VALIDATED SUCCESSFULLY")
    print("=" * 65)