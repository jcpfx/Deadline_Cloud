#!/usr/bin/env python3
"""
transcode_launch.py
Launch Deadline Cloud EXR step(s) → ProRes/H264 via Fargate.

Usage:
    # Transcode a single step
    python transcode_launch.py \\
        --job job-abc123 \\
        --step step-def456 \\
        --output transcode-output/MY_SHOT_prores.mov

    # Transcode multiple steps in parallel (auto-names outputs from manifest)
    python transcode_launch.py \\
        --job job-abc123 \\
        --steps step-111 step-222 step-333

    # Auto-detect all succeeded steps from a job
    python transcode_launch.py \\
        --job job-abc123 \\
        --auto \\
        --watch

    # Full example with all options
    python transcode_launch.py \\
        --job job-f3c7488ad28c4d7b8b73f63d8dc69f78 \\
        --steps step-172950b26bb0497eb8380c56e9dd0256 \\
                step-cdb7062ea5794dc3a869e99ced558e01 \\
                step-c5002deb5e6940a2b2c7a3c68e748570 \\
        --mode prores \\
        --fps 24000/1001 \\
        --watch

Setup (one-time):
    pip install boto3
    aws configure   # needs ECR, ECS, IAM, EC2, S3, CloudWatch Logs permissions
"""

import argparse
import json
import sys
import time
import boto3
from pathlib import Path

# ── Hard-coded to your account — edit these if things change ─────────────────
DEFAULTS = {
    "region":       "us-east-1",
    "account_id":   "501200255528",
    "bucket":       "cleanplatefx-bucket-1419213583",
    "farm_id":      "farm-4494c0749acf48a88e65768c71e285f0",
    "queue_id":     "queue-da1043cf04dd42f1982f5c4f7f1d57ad",
    "ecr_repo":     "deadline-transcode",
    "ecs_cluster":  "deadline-transcode-cluster",
    "exec_role":    "arn:aws:iam::501200255528:role/ecsTaskExecutionRole",
    "task_role":    "arn:aws:iam::501200255528:role/deadline-transcode-task-role",
    "log_group":    "/ecs/deadline-transcode",
    "fps":          "24000/1001",
    "mode":         "prores",
    "cpu":          "8192",
    "memory":       "16384",
    "prefetch":     "8",
    "ephemeral_storage_gib": 200,
}


def get_clients(region):
    return {
        "s3":       boto3.client("s3",       region_name=region),
        "ecs":      boto3.client("ecs",      region_name=region),
        "ec2":      boto3.client("ec2",      region_name=region),
        "logs":     boto3.client("logs",     region_name=region),
        "deadline": boto3.client("deadline", region_name=region),
    }


def get_succeeded_steps(deadline, farm_id, queue_id, job_id):
    """Return list of (step_id, step_name) for steps whose taskRunStatus is SUCCEEDED."""
    steps = []
    kwargs = {"farmId": farm_id, "queueId": queue_id, "jobId": job_id}
    while True:
        resp = deadline.list_steps(**kwargs)
        for s in resp["steps"]:
            if s["taskRunStatus"] == "SUCCEEDED":
                steps.append((s["stepId"], s.get("name", s["stepId"])))
        token = resp.get("nextToken")
        if not token:
            break
        kwargs["nextToken"] = token
    return steps


def get_first_filename_from_step(s3, bucket, farm_id, queue_id, job_id, step_id):
    """Peek at the first manifest in a step and return the first output filename."""
    prefix = f"DeadlineCloud/Manifests/{farm_id}/{queue_id}/{job_id}/{step_id}/"
    resp = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    if not resp.get("Contents"):
        raise ValueError(f"No manifests found for step {step_id}")
    key = resp["Contents"][0]["Key"]
    data = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
    first_path = data["paths"][0]["path"]
    # e.g. "VANITY_CENTER_comp_v005/VANITY_CENTER_comp_v005_00000.exr"
    # or   "FAMILY_Comp_v003_00000.exr"
    filename = Path(first_path).name  # strip subdir if present
    stem = filename.replace("_00000.exr", "").replace("_000000.exr", "")
    return stem


def get_default_subnet_and_sg(ec2):
    subnets = ec2.describe_subnets(
        Filters=[{"Name": "default-for-az", "Values": ["true"]}]
    )["Subnets"]
    if not subnets:
        raise RuntimeError("No default subnet found")
    subnet_id = subnets[0]["SubnetId"]

    sgs = ec2.describe_security_groups(
        Filters=[{"Name": "group-name", "Values": ["default"]}]
    )["SecurityGroups"]
    sg_id = sgs[0]["GroupId"]
    return subnet_id, sg_id


def build_task_def(family, image_uri, env_vars, d):
    return {
        "family": family,
        "networkMode": "awsvpc",
        "requiresCompatibilities": ["FARGATE"],
        "cpu": d["cpu"],
        "ephemeralStorage": {"sizeInGiB": d["ephemeral_storage_gib"]},
        "memory": d["memory"],
        "executionRoleArn": d["exec_role"],
        "taskRoleArn": d["task_role"],
        "containerDefinitions": [{
            "name": "transcoder",
            "image": image_uri,
            "essential": True,
            "environment": [{"name": k, "value": v} for k, v in env_vars.items()],
            "logConfiguration": {
                "logDriver": "awslogs",
                "options": {
                    "awslogs-group":         d["log_group"],
                    "awslogs-region":        d["region"],
                    "awslogs-stream-prefix": "transcode",
                    "awslogs-create-group":  "true",
                }
            }
        }]
    }


def register_and_launch(ecs, task_def, cluster, subnet_id, sg_id, region):
    arn = ecs.register_task_definition(**task_def)["taskDefinition"]["taskDefinitionArn"]
    result = ecs.run_task(
        cluster=cluster,
        taskDefinition=arn,
        launchType="FARGATE",
        networkConfiguration={
            "awsvpcConfiguration": {
                "subnets":        [subnet_id],
                "securityGroups": [sg_id],
                "assignPublicIp": "ENABLED",
            }
        }
    )
    failures = result.get("failures", [])
    if failures:
        raise RuntimeError(f"Task launch failed: {failures}")
    task_arn = result["tasks"][0]["taskArn"]
    task_id = task_arn.split("/")[-1]
    return task_arn, task_id


def watch_tasks(logs_client, log_group, task_ids, poll_interval=10):
    """Tail CloudWatch logs for all task IDs until they all finish."""
    print(f"\n[watch] monitoring {len(task_ids)} task(s)...")
    seen = {tid: set() for tid in task_ids}
    finished = set()

    while len(finished) < len(task_ids):
        time.sleep(poll_interval)
        for tid in task_ids:
            if tid in finished:
                continue
            stream = f"transcode/transcoder/{tid}"
            try:
                resp = logs_client.get_log_events(
                    logGroupName=log_group,
                    logStreamName=stream,
                    startFromHead=False,
                )
                for event in resp["events"]:
                    msg = event["message"]
                    if msg not in seen[tid]:
                        seen[tid].add(msg)
                        print(f"[{tid[:8]}] {msg}")
                        if "[done]" in msg or "exited with code" in msg:
                            finished.add(tid)
            except logs_client.exceptions.ResourceNotFoundException:
                pass  # stream not created yet

    print("\n[watch] all tasks finished.")


def main():
    p = argparse.ArgumentParser(description="Launch Deadline Cloud → Fargate transcodes")
    p.add_argument("--job",    required=True, nargs="+", help="Deadline job ID(s)")
    p.add_argument("--step",   help="Single step ID")
    p.add_argument("--steps",  nargs="+", help="Multiple step IDs (launched in parallel)")
    p.add_argument("--auto",   action="store_true",
                   help="Auto-detect steps: use all SUCCEEDED steps from the job")
    p.add_argument("--output", help="S3 output key (single step only)")
    p.add_argument("--mode",   default=DEFAULTS["mode"], choices=["prores", "h264"])
    p.add_argument("--fps",    default=DEFAULTS["fps"])
    p.add_argument("--farm",   default=DEFAULTS["farm_id"])
    p.add_argument("--queue",  default=DEFAULTS["queue_id"])
    p.add_argument("--bucket", default=DEFAULTS["bucket"])
    p.add_argument("--region", default=DEFAULTS["region"])
    p.add_argument("--watch",        action="store_true", help="Tail logs until all tasks finish")
    p.add_argument("--download",     action="store_true", help="Download outputs after tasks finish (implies --watch)")
    p.add_argument("--download-dir", default=r"D:\out",  help=r"Local directory for downloads (default: D:\out)")
    p.add_argument("--storage", type=int, default=200, help="Fargate ephemeral storage GiB (default 200)")
    p.add_argument("--dry-run", action="store_true", help="Print task defs without launching")
    args = p.parse_args()

    if sum(bool(x) for x in [args.step, args.steps, args.auto]) != 1:
        p.error("Provide exactly one of --step, --steps, or --auto")

    if (args.step or args.steps) and len(args.job) > 1:
        p.error("--step/--steps only work with a single --job")

    d = {**DEFAULTS, "region": args.region, "ephemeral_storage_gib": args.storage}
    clients = get_clients(args.region)
    s3, ecs, ec2, logs, deadline = (
        clients["s3"], clients["ecs"], clients["ec2"], clients["logs"], clients["deadline"],
    )

    image_uri = f"{d['account_id']}.dkr.ecr.{args.region}.amazonaws.com/{d['ecr_repo']}:latest"
    subnet_id, sg_id = get_default_subnet_and_sg(ec2)
    ext = "mov" if args.mode == "prores" else "mp4"

    launched = []

    # Build list of (job_id, step_id) pairs across all jobs
    job_steps = []
    for job_id in args.job:
        if args.auto:
            succeeded = get_succeeded_steps(deadline, args.farm, args.queue, job_id)
            if not succeeded:
                print(f"[auto] no SUCCEEDED steps found for {job_id[:16]}…, skipping.")
                continue
            print(f"[auto] {job_id[:16]}… — {len(succeeded)} succeeded step(s):")
            for sid, name in succeeded:
                print(f"  {sid[:16]}…  {name}")
            job_steps.extend((job_id, sid) for sid, _ in succeeded)
        else:
            step_ids = [args.step] if args.step else args.steps
            job_steps.extend((job_id, sid) for sid in step_ids)

    if not job_steps:
        print("[auto] no steps to transcode.")
        sys.exit(1)

    for job_id, step_id in job_steps:
        # Auto-detect output name from manifest if not specified
        if args.output and len(job_steps) == 1:
            output_key = args.output
            shot_name = Path(args.output).stem
        else:
            print(f"[setup] reading manifest for {step_id[:16]}...", end=" ", flush=True)
            shot_name = get_first_filename_from_step(
                s3, args.bucket, args.farm, args.queue, job_id, step_id
            )
            output_key = f"transcode-output/{shot_name}_{args.mode}.{ext}"
            print(f"→ {shot_name}")

        family = f"dt-{shot_name[:30].lower().replace('_', '-').replace(' ', '-')}"

        env_vars = {
            "BUCKET":               args.bucket,
            "FARM_ID":              args.farm,
            "QUEUE_ID":             args.queue,
            "JOB_ID":               job_id,
            "STEP_ID":              step_id,
            "MODE":                 args.mode,
            "FPS":                  args.fps,
            "OUTPUT_KEY":           output_key,
            "AWS_DEFAULT_REGION":   args.region,
            "PREFETCH":             d["prefetch"],
        }

        task_def = build_task_def(family, image_uri, env_vars, d)

        if args.dry_run:
            print(f"\n[dry-run] {shot_name}:")
            print(f"  step:   {step_id}")
            print(f"  output: s3://{args.bucket}/{output_key}")
            print(f"  family: {family}")
            continue

        print(f"[launch] {shot_name} → s3://{args.bucket}/{output_key}")
        task_arn, task_id = register_and_launch(ecs, task_def, d["ecs_cluster"], subnet_id, sg_id, args.region)
        print(f"         task: {task_id}")
        launched.append((shot_name, task_arn, task_id, output_key))

    if args.dry_run:
        return

    if not launched:
        return

    print(f"\n[summary] {len(launched)} task(s) running:")
    for shot_name, task_arn, task_id, output_key in launched:
        print(f"  {shot_name}: {task_id}")
        print(f"    output: s3://{args.bucket}/{output_key}")

    print(f"\n[logs] watch with:")
    print(f"  aws logs tail {d['log_group']} --follow --region {args.region}")

    if args.watch or args.download:
        task_ids = [t[2] for t in launched]
        watch_tasks(logs, d["log_group"], task_ids)

    if args.download:
        out_dir = Path(args.download_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        print(f"\n[download] saving to {out_dir} ...")
        for shot_name, _, _, output_key in launched:
            local_path = out_dir / Path(output_key).name
            print(f"  {Path(output_key).name} ...", end=" ", flush=True)
            s3.download_file(args.bucket, output_key, str(local_path))
            print("done")
        print("[download] all files saved.")
    else:
        print("\n[download] grab your files:")
        for shot_name, _, _, output_key in launched:
            print(f"  aws s3 cp s3://{args.bucket}/{output_key} {args.download_dir}\\{Path(output_key).name}")


if __name__ == "__main__":
    main()
