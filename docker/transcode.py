#!/usr/bin/env python3
"""
transcode.py — runs inside Fargate container
1. Fetches all manifests for a given step
2. Collects all (frame_name, hash) entries, sorted by filename
3. Downloads blobs in parallel to a temp directory as numbered EXRs
4. Runs FFmpeg on the image sequence
5. Uploads output to S3
"""

import boto3
import json
import os
import subprocess
import sys
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

# ── Env vars ──────────────────────────────────────────────────────────────────
BUCKET      = os.environ["BUCKET"]
FARM_ID     = os.environ["FARM_ID"]
QUEUE_ID    = os.environ["QUEUE_ID"]
JOB_ID      = os.environ["JOB_ID"]
STEP_ID     = os.environ["STEP_ID"]
MODE        = os.environ.get("MODE", "h264")
FPS         = os.environ.get("FPS", "24000/1001")
OUTPUT_KEY  = os.environ.get("OUTPUT_KEY", f"transcode-output/{JOB_ID}.mp4")
REGION      = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
WORKERS     = int(os.environ.get("PREFETCH", "8"))

MANIFEST_PREFIX = f"DeadlineCloud/Manifests/{FARM_ID}/{QUEUE_ID}/{JOB_ID}/{STEP_ID}/"
DATA_PREFIX     = "DeadlineCloud/Data/"

s3 = boto3.client("s3", region_name=REGION)


def list_manifests():
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for page in paginator.paginate(Bucket=BUCKET, Prefix=MANIFEST_PREFIX):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    print(f"[manifest] found {len(keys)} manifest(s)", flush=True)
    return keys


def parse_manifest(key):
    resp = s3.get_object(Bucket=BUCKET, Key=key)
    data = json.loads(resp["Body"].read())
    return [(entry["path"], entry["hash"]) for entry in data["paths"]]


def collect_frames(manifest_keys):
    all_frames = []
    for key in manifest_keys:
        all_frames.extend(parse_manifest(key))
    all_frames.sort(key=lambda x: x[0])
    print(f"[frames] total frames: {len(all_frames)}", flush=True)
    return all_frames


def blob_key(hash_val):
    return f"{DATA_PREFIX}{hash_val}.xxh128"


def download_frame(args):
    idx, name, hash_val, out_dir = args
    key = blob_key(hash_val)
    out_path = os.path.join(out_dir, f"frame_{idx:06d}.exr")
    resp = s3.get_object(Bucket=BUCKET, Key=key)
    with open(out_path, "wb") as f:
        f.write(resp["Body"].read())
    return idx, name


def download_all_frames(frames, out_dir):
    """Download all frames in parallel to out_dir as frame_000000.exr etc."""
    total = len(frames)
    args = [(i, name, hash_val, out_dir) for i, (name, hash_val) in enumerate(frames)]
    completed = 0
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for idx, name in pool.map(download_frame, args):
            completed += 1
            if completed % 50 == 0:
                print(f"[download] {completed}/{total} ({name})", flush=True)
    print(f"[download] all {total} frames downloaded", flush=True)


def build_ffmpeg_cmd(input_pattern, output_path):
    if MODE == "prores":
        codec_args = [
            "-c:v", "prores_ks",
            "-profile:v", "2",
            "-vendor", "apl0",
            "-pix_fmt", "yuv422p10le",
        ]
    else:
        codec_args = [
            "-c:v", "libx264",
            "-preset", "slow",
            "-crf", "18",
            "-pix_fmt", "yuv420p",
            "-movflags", "+faststart",
        ]

    cmd = [
        "ffmpeg", "-y",
        "-threads", "0",
        "-framerate", FPS,
        "-i", input_pattern,
        *codec_args,
        "-r", FPS,
        output_path,
    ]
    return cmd


def run_ffmpeg(frames):
    tmp_dir = tempfile.mkdtemp(prefix="exr_frames_")
    ext = "mov" if MODE == "prores" else "mp4"
    out_path = tempfile.mktemp(suffix=f".{ext}")

    print(f"[download] saving frames to {tmp_dir}", flush=True)
    download_all_frames(frames, tmp_dir)

    total_frames = len(frames)
    input_pattern = os.path.join(tmp_dir, "frame_%06d.exr")
    cmd = build_ffmpeg_cmd(input_pattern, out_path)
    # Add -progress to get machine-readable progress on stdout (newline-delimited)
    cmd.insert(1, "-progress")
    cmd.insert(2, "pipe:1")
    print(f"[ffmpeg] launching: {' '.join(cmd)}", flush=True)
    print(f"[ffmpeg] encoding {total_frames} frames...", flush=True)

    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    # Log stderr in background (header info, warnings, errors)
    def log_stderr():
        for line in proc.stderr:
            print(f"[ffmpeg] {line.decode(errors='replace').rstrip()}", flush=True)
    threading.Thread(target=log_stderr, daemon=True).start()

    # Parse -progress output on stdout for periodic updates.
    # Read raw bytes and split manually — some ffmpeg builds use \r not \n.
    last_logged = 0
    current_frame = 0
    speed = "N/A"
    buf = b""
    while True:
        chunk = proc.stdout.read(1024)
        if not chunk:
            break
        buf += chunk
        # Split on any line ending (\r\n, \n, or \r)
        while b"\n" in buf or b"\r" in buf:
            # Find earliest line break
            idx_n = buf.find(b"\n")
            idx_r = buf.find(b"\r")
            if idx_n == -1:
                idx = idx_r
            elif idx_r == -1:
                idx = idx_n
            else:
                idx = min(idx_n, idx_r)
            raw_line = buf[:idx]
            # Skip \r\n as one break
            if idx < len(buf) - 1 and buf[idx:idx+2] == b"\r\n":
                buf = buf[idx+2:]
            else:
                buf = buf[idx+1:]
            line = raw_line.decode(errors="replace").strip()
            if not line:
                continue
            if line.startswith("frame="):
                try:
                    current_frame = int(line.split("=", 1)[1])
                except ValueError:
                    pass
            elif line.startswith("speed="):
                speed = line.split("=", 1)[1]
                if current_frame - last_logged >= 100 or current_frame >= total_frames:
                    pct = min(100.0, 100.0 * current_frame / total_frames) if total_frames else 0
                    print(f"[ffmpeg] frame {current_frame}/{total_frames}"
                          f" ({pct:.1f}%) speed={speed}", flush=True)
                    last_logged = current_frame

    proc.wait()

    if proc.returncode != 0:
        print(f"[ffmpeg] exited with code {proc.returncode}", flush=True)
        sys.exit(1)

    print(f"[ffmpeg] encode complete → {out_path}", flush=True)

    # Cleanup frames
    for f in Path(tmp_dir).glob("*.exr"):
        f.unlink()
    os.rmdir(tmp_dir)

    return out_path


def upload_output(local_path):
    key = OUTPUT_KEY
    print(f"[upload] uploading to s3://{BUCKET}/{key} ...", flush=True)
    s3.upload_file(
        local_path, BUCKET, key,
        ExtraArgs={"ContentType": "video/mp4" if MODE == "h264" else "video/quicktime"},
        Config=boto3.s3.transfer.TransferConfig(
            multipart_threshold=8 * 1024 * 1024,
            max_concurrency=16,
            multipart_chunksize=16 * 1024 * 1024,
        )
    )
    print(f"[upload] done → s3://{BUCKET}/{key}", flush=True)


def main():
    print(f"[start] job={JOB_ID} step={STEP_ID} mode={MODE} fps={FPS}", flush=True)
    manifest_keys = list_manifests()
    frames = collect_frames(manifest_keys)
    local_video = run_ffmpeg(frames)
    upload_output(local_video)
    os.unlink(local_video)
    print("[done]", flush=True)


if __name__ == "__main__":
    main()
