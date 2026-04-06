import json
import os
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
import threading

import boto3
from botocore.config import Config as BotoConfig

# --- CONFIG ---
FARM_ID = "farm-4494c0749acf48a88e65768c71e285f0"
QUEUE_ID = "queue-da1043cf04dd42f1982f5c4f7f1d57ad"
S3_BUCKET = "cleanplatefx-bucket-1419213583"
S3_PREFIX = "DeadlineCloud/Data"
S3_MANIFESTS_PREFIX = f"DeadlineCloud/Manifests/{FARM_ID}/{QUEUE_ID}"
MAX_PARALLEL = 50       # concurrent file downloads
MAX_RETRIES = 3         # retries per file before giving up
CHUNK_SIZE = 8 * 1024 * 1024  # 8MB read buffer

# Shared S3 client with large connection pool
_s3_client = None
_s3_lock = threading.Lock()

def get_s3():
    global _s3_client
    if _s3_client is None:
        with _s3_lock:
            if _s3_client is None:
                _s3_client = boto3.client("s3", config=BotoConfig(
                    max_pool_connections=MAX_PARALLEL + 10,
                    retries={"max_attempts": 3, "mode": "adaptive"},
                    read_timeout=30,
                    connect_timeout=10,
                ))
    return _s3_client


def get_manifests(job_id, step_id=None):
    """Fetch output manifest files directly from S3, bypassing the CLI."""
    s3 = get_s3()
    prefix = f"{S3_MANIFESTS_PREFIX}/{job_id}"
    if step_id:
        prefix += f"/{step_id}"

    try:
        # List all manifest objects for this job/step
        manifest_keys = []
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith("_output"):
                    manifest_keys.append(obj["Key"])

        if not manifest_keys:
            print("no output manifests found in S3")
            return []

        # Download and parse each manifest
        entries = []
        seen_hashes = set()
        for key in manifest_keys:
            resp = s3.get_object(Bucket=S3_BUCKET, Key=key)
            manifest = json.loads(resp["Body"].read())
            for p in manifest["paths"]:
                if p["hash"] not in seen_hashes:
                    seen_hashes.add(p["hash"])
                    entries.append({
                        "hash": p["hash"],
                        "path": p["path"],
                        "size": p["size"],
                    })
        return entries
    except Exception as e:
        print(f"Failed to get manifests: {e}")
        return []


def download_file(entry, output_dir):
    """Download a single file from S3 with retries."""
    s3_key = f"{S3_PREFIX}/{entry['hash']}.xxh128"
    local_path = os.path.join(output_dir, entry["path"])

    if os.path.exists(local_path) and os.path.getsize(local_path) == entry["size"]:
        return "skipped", entry["size"]

    os.makedirs(os.path.dirname(local_path), exist_ok=True)

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            s3 = get_s3()
            resp = s3.get_object(Bucket=S3_BUCKET, Key=s3_key)
            with open(local_path, "wb") as f:
                while True:
                    chunk = resp["Body"].read(CHUNK_SIZE)
                    if not chunk:
                        break
                    f.write(chunk)
            return "ok", entry["size"]
        except Exception as e:
            if os.path.exists(local_path):
                os.remove(local_path)
            if attempt < MAX_RETRIES:
                time.sleep(1 * attempt)  # backoff
                continue
            return f"FAILED: {e}", 0


def main():
    print("=== Fast Parallel Deadline Cloud Downloader ===\n")

    print("Enter one job per line. Format:")
    print("  job-xxxx                          (all steps)")
    print("  job-xxxx step-1111 step-2222 ...  (specific steps)")
    print("")
    print("Example:")
    print("  job-fb10bea7f1604bdeb3f20920d76c3170")
    print("  job-aaaaaaaaaaaaaa step-111111111111 step-222222222222")
    print("")
    print("Press Enter on an empty line when done.\n")

    jobs = []
    while True:
        line = input("> ").strip()
        if not line:
            break
        parts = line.split()
        job_id = parts[0]
        step_ids = [p for p in parts[1:] if p.startswith("step-")]
        if step_ids:
            for step_id in step_ids:
                jobs.append((job_id, step_id))
        else:
            jobs.append((job_id, None))

    if not jobs:
        print("No jobs entered.")
        return

    # Gather manifests
    print(f"\nFetching manifests for {len(jobs)} job(s)...")
    all_entries = []
    for job_id, step_id in jobs:
        label = job_id + (f" / {step_id}" if step_id else "")
        print(f"  {label}...", end=" ", flush=True)
        entries = get_manifests(job_id, step_id)
        print(f"{len(entries)} files")
        all_entries.extend(entries)

    if not all_entries:
        print("No files to download.")
        return

    total_size_gb = sum(e["size"] for e in all_entries) / (1024**3)
    print(f"\nTotal: {len(all_entries)} files, {total_size_gb:.2f} GB")

    output_dir = input("\nDownload directory: ").strip()
    if not output_dir:
        print("No directory specified.")
        return
    os.makedirs(output_dir, exist_ok=True)

    print(f"\nDownloading with {MAX_PARALLEL} parallel streams...\n")

    # Download
    start_time = time.time()
    completed = 0
    failed_entries = []
    skipped = 0
    bytes_downloaded = 0

    with ThreadPoolExecutor(max_workers=MAX_PARALLEL) as pool:
        futures = {
            pool.submit(download_file, entry, output_dir): entry
            for entry in all_entries
        }
        for future in as_completed(futures):
            status, size = future.result()
            completed += 1
            if status == "ok":
                bytes_downloaded += size
            elif status == "skipped":
                skipped += 1
            else:
                entry = futures[future]
                failed_entries.append(entry)
                print(f"  FAILED: {entry['path']} - {status}")

            if completed % 50 == 0 or completed == len(all_entries):
                elapsed = time.time() - start_time
                speed_mb = (bytes_downloaded / (1024**2)) / elapsed if elapsed > 0 else 0
                pct = completed / len(all_entries) * 100
                print(f"  [{completed}/{len(all_entries)}] {pct:.0f}% - {speed_mb:.1f} MB/s")

    # Retry failed files with fewer parallel streams
    if failed_entries:
        print(f"\n--- Retrying {len(failed_entries)} failed files (10 streams) ---\n")
        still_failed = []
        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = {
                pool.submit(download_file, entry, output_dir): entry
                for entry in failed_entries
            }
            for future in as_completed(futures):
                status, size = future.result()
                entry = futures[future]
                if status == "ok":
                    bytes_downloaded += size
                    print(f"  RECOVERED: {entry['path']}")
                elif status == "skipped":
                    pass
                else:
                    still_failed.append(entry)
                    print(f"  STILL FAILED: {entry['path']} - {status}")
        failed_entries = still_failed

    elapsed = time.time() - start_time
    total_dl_gb = bytes_downloaded / (1024**3)
    avg_speed = (bytes_downloaded / (1024**2)) / elapsed if elapsed > 0 else 0

    print(f"\n=== DONE ===")
    print(f"  Downloaded: {len(all_entries) - len(failed_entries) - skipped} files ({total_dl_gb:.2f} GB)")
    print(f"  Skipped:    {skipped} (already existed)")
    print(f"  Failed:     {len(failed_entries)}")
    print(f"  Time:       {elapsed:.0f}s")
    print(f"  Avg speed:  {avg_speed:.1f} MB/s")
    if failed_entries:
        print(f"\n  Failed files:")
        for e in failed_entries:
            print(f"    {e['path']}")


if __name__ == "__main__":
    main()
