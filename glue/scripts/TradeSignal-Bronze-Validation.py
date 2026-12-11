import boto3
import zipfile
import tempfile
import os
import json
import csv
import io
import time
import re
from datetime import datetime, timezone
from collections import Counter

# =====================================================
# TRADESIGNAL - BRONZE VALIDATION
# =====================================================

BUCKET = "tradesignal-data-lake-2026"

DATASETS = {
    "sec_insider_345": {
        "source": "bronze/sec_insider_345/",
        "target": "temp/sec_insider_345/",
        "expected_archives": 83
    },
    "sec_13f": {
        "source": "bronze/sec_13f/",
        "target": "temp/sec_13f/",
        "expected_archives": 54
    }
}

REPORT_PREFIX = "temp/validation_reports/"

s3 = boto3.client("s3")
start_time = time.time()

run_id = datetime.now(timezone.utc).strftime(
    "%Y%m%dT%H%M%S%fZ"
)

results = []
errors = []
summaries = []

# =====================================================
# LIST ALL S3 OBJECTS
# =====================================================

def list_objects(prefix):

    objects = {}

    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix
    ):
        for obj in page.get("Contents", []):
            if not obj["Key"].endswith("/"):
                objects[obj["Key"]] = obj["Size"]

    return objects


# =====================================================
# DETERMINE EXTRACTED FOLDER NAME
# =====================================================

def get_folder_name(dataset, archive_name):

    stem = os.path.splitext(archive_name)[0]

    if dataset == "sec_insider_345":

        match = re.match(
            r"^(\d{4}q[1-4])_form345$",
            stem,
            re.IGNORECASE
        )

        if not match:
            raise ValueError(
                f"Unexpected archive name: {archive_name}"
            )

        return match.group(1).lower()

    return stem


# =====================================================
# RECORD VALIDATION RESULT
# =====================================================

def record_result(
    dataset,
    archive,
    filename,
    expected_bytes,
    actual_bytes,
    status
):

    results.append({
        "dataset": dataset,
        "archive": archive,
        "filename": filename,
        "expected_bytes": expected_bytes,
        "actual_bytes": actual_bytes,
        "status": status
    })


# =====================================================
# VALIDATE DATASETS
# =====================================================

print("=" * 65)
print("TRADESIGNAL BRONZE VALIDATION STARTED")
print("=" * 65)

for dataset, config in DATASETS.items():

    print(f"\nVALIDATING DATASET: {dataset}")

    source_objects = list_objects(config["source"])
    target_objects = list_objects(config["target"])

    archives = sorted([
        key for key in source_objects
        if key.lower().endswith(".zip")
    ])

    expected_count = config["expected_archives"]

    print(f"Expected archives: {expected_count}")
    print(f"Actual archives: {len(archives)}")

    if len(archives) != expected_count:

        errors.append(
            f"{dataset}: Expected {expected_count} "
            f"archives, found {len(archives)}"
        )

    expected_keys = set()
    seen_folders = set()

    valid_archives = 0
    failed_archives = 0

    expected_files = 0
    validated_files = 0
    validated_bytes = 0

    for index, archive_key in enumerate(archives, 1):

        archive_name = os.path.basename(archive_key)

        print(
            f"\n[{index}/{len(archives)}] "
            f"{archive_name}"
        )

        archive_valid = True

        try:

            folder = get_folder_name(
                dataset,
                archive_name
            )

            if folder in seen_folders:
                raise ValueError(
                    f"Duplicate archive folder: {folder}"
                )

            seen_folders.add(folder)

            destination = (
                config["target"] + folder + "/"
            )

            with tempfile.TemporaryDirectory() as tmp:

                local_zip = os.path.join(
                    tmp,
                    archive_name
                )

                s3.download_file(
                    BUCKET,
                    archive_key,
                    local_zip
                )

                with zipfile.ZipFile(local_zip) as z:

                    members = [
                        item for item in z.infolist()
                        if not item.is_dir()
                        and item.filename.lower().endswith(
                            ".tsv"
                        )
                    ]

                    if not members:
                        raise ValueError(
                            "No TSV files found in archive"
                        )

                    for member in members:

                        filename = os.path.basename(
                            member.filename
                        )

                        expected_size = member.file_size

                        target_key = destination + filename

                        if target_key in expected_keys:
                            raise ValueError(
                                f"Duplicate target: {target_key}"
                            )

                        expected_keys.add(target_key)

                        expected_files += 1

                        actual_size = target_objects.get(
                            target_key
                        )

                        if actual_size is None:

                            status = "MISSING"

                        elif actual_size != expected_size:

                            status = "SIZE_MISMATCH"

                        elif actual_size == 0:

                            status = "EMPTY_FILE"

                        else:

                            status = "PASS"

                            validated_files += 1
                            validated_bytes += actual_size

                        record_result(
                            dataset,
                            archive_name,
                            filename,
                            expected_size,
                            actual_size,
                            status
                        )

                        if status != "PASS":

                            archive_valid = False

                            errors.append(
                                f"{status}: {target_key}"
                            )

                        print(
                            f"{status}: {filename} | "
                            f"Expected: {expected_size:,} | "
                            f"Actual: {actual_size}"
                        )

        except Exception as e:

            archive_valid = False

            errors.append(
                f"{archive_name}: {str(e)}"
            )

            print(f"ERROR: {str(e)}")

        if archive_valid:

            valid_archives += 1

            print(f"ARCHIVE PASSED: {archive_name}")

        else:

            failed_archives += 1

            print(f"ARCHIVE FAILED: {archive_name}")

    # =================================================
    # CHECK FOR UNEXPECTED EXTRACTED TSV FILES
    # =================================================

    actual_tsv_keys = {
        key for key in target_objects
        if key.lower().endswith(".tsv")
    }

    unexpected = actual_tsv_keys - expected_keys

    for key in sorted(unexpected):

        errors.append(
            f"UNEXPECTED_FILE: {key}"
        )

        record_result(
            dataset,
            "",
            key,
            None,
            target_objects[key],
            "UNEXPECTED_FILE"
        )

    summary = {
        "dataset": dataset,
        "expected_archives": expected_count,
        "source_archives": len(archives),
        "valid_archives": valid_archives,
        "failed_archives": failed_archives,
        "expected_tsv_files": expected_files,
        "validated_tsv_files": validated_files,
        "unexpected_tsv_files": len(unexpected),
        "validated_bytes": validated_bytes,
        "validated_gib": round(
            validated_bytes / 1024**3,
            3
        )
    }

    summaries.append(summary)

    print("\nDATASET SUMMARY")
    print(json.dumps(summary, indent=4))


# =====================================================
# FINAL VALIDATION SUMMARY
# =====================================================

status_counts = Counter(
    row["status"] for row in results
)

final_summary = {
    "run_id": run_id,
    "status": "PASSED" if not errors else "FAILED",
    "expected_archives": sum(
        x["expected_archives"] for x in summaries
    ),
    "source_archives": sum(
        x["source_archives"] for x in summaries
    ),
    "valid_archives": sum(
        x["valid_archives"] for x in summaries
    ),
    "failed_archives": sum(
        x["failed_archives"] for x in summaries
    ),
    "expected_tsv_files": sum(
        x["expected_tsv_files"] for x in summaries
    ),
    "validated_tsv_files": status_counts["PASS"],
    "missing_files": status_counts["MISSING"],
    "size_mismatches": status_counts["SIZE_MISMATCH"],
    "empty_files": status_counts["EMPTY_FILE"],
    "unexpected_files": status_counts["UNEXPECTED_FILE"],
    "total_validated_bytes": sum(
        x["validated_bytes"] for x in summaries
    ),
    "total_validated_gib": round(
        sum(
            x["validated_bytes"] for x in summaries
        ) / 1024**3,
        3
    ),
    "execution_minutes": round(
        (time.time() - start_time) / 60,
        2
    ),
    "datasets": summaries,
    "errors": errors
}

# =====================================================
# SAVE DETAILED CSV REPORT
# =====================================================

csv_buffer = io.StringIO()

fieldnames = [
    "dataset",
    "archive",
    "filename",
    "expected_bytes",
    "actual_bytes",
    "status"
]

writer = csv.DictWriter(
    csv_buffer,
    fieldnames=fieldnames
)

writer.writeheader()
writer.writerows(results)

report_path = REPORT_PREFIX + run_id + "/"

s3.put_object(
    Bucket=BUCKET,
    Key=report_path + "validation_details.csv",
    Body=csv_buffer.getvalue().encode("utf-8"),
    ContentType="text/csv"
)

# =====================================================
# SAVE JSON SUMMARY
# =====================================================

s3.put_object(
    Bucket=BUCKET,
    Key=report_path + "validation_summary.json",
    Body=json.dumps(
        final_summary,
        indent=4
    ).encode("utf-8"),
    ContentType="application/json"
)

# =====================================================
# CLOUDWATCH FINAL OUTPUT
# =====================================================

print("\n" + "=" * 65)
print("TRADESIGNAL FINAL VALIDATION SUMMARY")
print("=" * 65)

print(json.dumps(final_summary, indent=4))

print(
    f"\nReports saved to: "
    f"s3://{BUCKET}/{report_path}"
)

if errors:

    raise RuntimeError(
        f"Validation failed with "
        f"{len(errors)} errors. "
        f"Check the validation reports."
    )

print("\nALL SEC ARCHIVES VALIDATED SUCCESSFULLY")
print("=" * 65)