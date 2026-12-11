import boto3
import zipfile
import tempfile
import os
import time
import json
from boto3.s3.transfer import TransferConfig

BUCKET = "tradesignal-data-lake-2026"

DATASETS = {
    "sec_insider_345": 83,
    "sec_13f": 54
}

s3 = boto3.client("s3")

transfer_config = TransferConfig(
    multipart_threshold=8 * 1024 * 1024,
    multipart_chunksize=8 * 1024 * 1024,
    max_concurrency=1,
    use_threads=False
)

start_time = time.time()

completed = 0
skipped = 0
failed = 0
total_files = 0
total_bytes = 0
failures = []


def list_zip_files(prefix):
    archives = []

    paginator = s3.get_paginator("list_objects_v2")

    for page in paginator.paginate(
        Bucket=BUCKET,
        Prefix=prefix
    ):
        for obj in page.get("Contents", []):
            if obj["Key"].lower().endswith(".zip"):
                archives.append(obj)

    return sorted(archives, key=lambda x: x["Key"])


def get_checkpoint(key):
    try:
        response = s3.get_object(
            Bucket=BUCKET,
            Key=key
        )
        return json.loads(response["Body"].read())
    except s3.exceptions.NoSuchKey:
        return None


print("=" * 60)
print("TRADESIGNAL FULL HISTORICAL SEC EXTRACTION")
print("=" * 60)

# Validate archive counts before extraction

inventory = {}

for dataset, expected_count in DATASETS.items():

    prefix = f"bronze/{dataset}/"
    archives = list_zip_files(prefix)

    inventory[dataset] = archives

    print(
        f"{dataset}: Found {len(archives)} ZIP files "
        f"| Expected: {expected_count}"
    )

    if len(archives) != expected_count:
        raise RuntimeError(
            f"Archive count mismatch for {dataset}"
        )


# Extract archives sequentially

for dataset, archives in inventory.items():

    print("\n" + "=" * 60)
    print(f"PROCESSING DATASET: {dataset}")
    print("=" * 60)

    for index, obj in enumerate(archives, 1):

        source_key = obj["Key"]
        archive_name = os.path.basename(source_key)

        archive_id = os.path.splitext(archive_name)[0]

        if archive_id.endswith("_form345"):
            archive_id = archive_id[:-8]

        destination = f"temp/{dataset}/{archive_id}/"

        checkpoint_key = (
            f"temp/extraction_checkpoints/"
            f"{dataset}/{archive_id}.json"
        )

        print(
            f"\n[{index}/{len(archives)}] "
            f"{archive_name}"
        )

        try:

            checkpoint = get_checkpoint(checkpoint_key)

            if (
                checkpoint
                and checkpoint.get("etag") == obj["ETag"]
                and checkpoint.get("source_key") == source_key
            ):
                skipped += 1
                print("SKIPPED: Previously completed")
                continue

            archive_files = 0
            archive_bytes = 0

            with tempfile.TemporaryDirectory() as workdir:

                local_zip = os.path.join(
                    workdir,
                    "archive.zip"
                )

                s3.download_file(
                    BUCKET,
                    source_key,
                    local_zip,
                    Config=transfer_config
                )

                with zipfile.ZipFile(local_zip, "r") as z:

                    for member in z.infolist():

                        if member.is_dir():
                            continue

                        if not member.filename.lower().endswith(
                            ".tsv"
                        ):
                            continue

                        filename = os.path.basename(
                            member.filename
                        )

                        target_key = destination + filename

                        with z.open(member, "r") as stream:

                            s3.upload_fileobj(
                                stream,
                                BUCKET,
                                target_key,
                                Config=transfer_config
                            )

                        metadata = s3.head_object(
                            Bucket=BUCKET,
                            Key=target_key
                        )

                        if metadata["ContentLength"] != member.file_size:
                            raise RuntimeError(
                                f"Size mismatch: {filename}"
                            )

                        archive_files += 1
                        archive_bytes += member.file_size

                        print(
                            f"SUCCESS: {filename} | "
                            f"{member.file_size:,} bytes"
                        )

            if archive_files == 0:
                raise RuntimeError("No TSV files extracted")

            checkpoint_data = {
                "source_key": source_key,
                "etag": obj["ETag"],
                "files_extracted": archive_files,
                "bytes_extracted": archive_bytes,
                "status": "COMPLETED"
            }

            s3.put_object(
                Bucket=BUCKET,
                Key=checkpoint_key,
                Body=json.dumps(checkpoint_data),
                ContentType="application/json"
            )

            completed += 1
            total_files += archive_files
            total_bytes += archive_bytes

            print(
                f"ARCHIVE COMPLETED: {archive_name}"
            )

        except Exception as e:

            failed += 1

            failures.append({
                "archive": source_key,
                "error": str(e)
            })

            print(f"FAILED: {archive_name} | {str(e)}")


elapsed = time.time() - start_time

print("\n" + "=" * 60)
print("TRADESIGNAL EXTRACTION SUMMARY")
print("=" * 60)

print(f"Archives completed: {completed}")
print(f"Archives skipped: {skipped}")
print(f"Archives failed: {failed}")
print(f"TSV files extracted: {total_files:,}")
print(f"Total extracted bytes: {total_bytes:,}")
print(f"Extracted GB: {total_bytes / 1024**3:.2f}")
print(f"Execution minutes: {elapsed / 60:.2f}")

for failure in failures:
    print(json.dumps(failure))

if failed > 0:
    raise RuntimeError(
        f"{failed} archives failed. "
        "Review logs and restart the job."
    )

print("ALL SEC ARCHIVES PROCESSED SUCCESSFULLY")