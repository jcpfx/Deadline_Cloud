import subprocess
from concurrent.futures import ThreadPoolExecutor, as_completed

# --- CONFIG ---
FARM_ID = "farm-4494c0749acf48a88e65768c71e285f0"
QUEUE_ID = "queue-da1043cf04dd42f1982f5c4f7f1d57ad"
MAX_PARALLEL = 6  # number of simultaneous downloads

def download(job_id, step_id=None):
    label = job_id + (f" / {step_id}" if step_id else "")
    cmd = [
        "deadline", "job", "download-output",
        "--farm-id", FARM_ID,
        "--queue-id", QUEUE_ID,
        "--job-id", job_id,
        "--yes",
        "--output", "verbose",
    ]
    if step_id:
        cmd += ["--step-id", step_id]

    print(f"\n>>> Starting: {label}")
    result = subprocess.run(cmd)
    if result.returncode != 0:
        print(f"\n>>> FAILED: {label} (exit code {result.returncode})")
    else:
        print(f"\n>>> Done: {label}")
    return label, result.returncode

def main():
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

    print(f"\nDownloading {len(jobs)} job(s), {MAX_PARALLEL} at a time...\n")

    with ThreadPoolExecutor(max_workers=MAX_PARALLEL) as pool:
        futures = {pool.submit(download, job_id, step_id): (job_id, step_id)
                   for job_id, step_id in jobs}
        results = []
        for future in as_completed(futures):
            label, code = future.result()
            results.append((label, code))

    print("\n\n=== SUMMARY ===")
    for label, code in results:
        status = "OK" if code == 0 else f"FAILED ({code})"
        print(f"  {label}: {status}")

if __name__ == "__main__":
    main()
