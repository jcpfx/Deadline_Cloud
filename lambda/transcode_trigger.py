"""
transcode_trigger.py — Lambda handler
Triggered by EventBridge when a Deadline Cloud step completes.
If the step SUCCEEDED and produced image sequences, launches a Fargate transcode.
"""

import boto3
import json
import logging
import os
import re

logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ── Config from environment variables ─────────────────────────────────────────
BUCKET       = os.environ["BUCKET"]
FARM_ID      = os.environ["FARM_ID"]
QUEUE_ID     = os.environ["QUEUE_ID"]
ACCOUNT_ID   = os.environ["ACCOUNT_ID"]
REGION       = os.environ.get("REGION", "us-east-1")
ECR_REPO     = os.environ["ECR_REPO"]
ECS_CLUSTER  = os.environ["ECS_CLUSTER"]
EXEC_ROLE    = os.environ["EXEC_ROLE_ARN"]
TASK_ROLE    = os.environ["TASK_ROLE_ARN"]
LOG_GROUP    = os.environ["LOG_GROUP"]
SUBNET_ID    = os.environ["SUBNET_ID"]
SG_ID        = os.environ["SECURITY_GROUP_ID"]
MODE         = os.environ.get("MODE", "prores")
FPS          = os.environ.get("FPS", "24000/1001")
DRY_RUN      = os.environ.get("DRY_RUN", "false").lower() == "true"

IMAGE_EXTENSIONS = {
    "exr", "sxr", "mxr", "png", "tif", "tiff",
    "dpx", "cin", "jpg", "jpeg", "tga", "bmp", "hdr", "sgi", "psd",
}

s3 = boto3.client("s3", region_name=REGION)
ecs = boto3.client("ecs", region_name=REGION)
deadline = boto3.client("deadline", region_name=REGION)


def handler(event, context):
    detail = event.get("detail", {})
    farm_id  = detail.get("farmId", "")
    queue_id = detail.get("queueId", "")
    job_id   = detail.get("jobId", "")
    step_id  = detail.get("stepId", "")

    logger.info(f"Event: farm={farm_id} queue={queue_id} job={job_id} step={step_id}")

    # Guard: only process our farm/queue
    if farm_id != FARM_ID or queue_id != QUEUE_ID:
        logger.info("Skipping: wrong farm/queue")
        return {"skipped": "wrong farm/queue"}

    # Verify step actually succeeded
    step_info = deadline.get_step(
        farmId=farm_id, queueId=queue_id, jobId=job_id, stepId=step_id
    )
    status = step_info.get("taskRunStatus")
    if status != "SUCCEEDED":
        logger.info(f"Skipping: step status is {status}")
        return {"skipped": f"step status is {status}"}

    # Check manifest — is this an image sequence?
    shot_name = get_shot_name_if_image_seq(farm_id, queue_id, job_id, step_id)
    if not shot_name:
        logger.info("Skipping: not an image sequence step")
        return {"skipped": "not an image sequence step"}

    # Check if output already exists (guard against duplicate events)
    ext = "mov" if MODE == "prores" else "mp4"
    output_key = f"transcode-output/{shot_name}_{MODE}.{ext}"
    if output_exists(output_key):
        logger.info(f"Skipping: output already exists at {output_key}")
        return {"skipped": "output already exists"}

    if DRY_RUN:
        logger.info(f"DRY_RUN: would launch transcode for {shot_name} → {output_key}")
        return {"dry_run": True, "shot": shot_name, "output_key": output_key}

    # Launch Fargate transcode
    task_id = launch_fargate_task(job_id, step_id, shot_name, output_key)
    logger.info(f"Launched transcode: {shot_name} → task {task_id}")
    return {"launched": task_id, "shot": shot_name, "output_key": output_key}


def get_shot_name_if_image_seq(farm_id, queue_id, job_id, step_id):
    """Return shot name stem if the step produced image sequences, else None."""
    prefix = f"DeadlineCloud/Manifests/{farm_id}/{queue_id}/{job_id}/{step_id}/"
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, MaxKeys=1)
    if not resp.get("Contents"):
        return None

    key = resp["Contents"][0]["Key"]
    data = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    if not data.get("paths"):
        return None

    first_path = data["paths"][0]["path"]
    ext = first_path.rsplit(".", 1)[-1].lower() if "." in first_path else ""
    if ext not in IMAGE_EXTENSIONS:
        return None

    # Derive shot name: strip trailing frame number + extension
    filename = first_path.split("/")[-1]
    stem = re.sub(r"_\d+\.\w+$", "", filename)
    return stem


def output_exists(output_key):
    """Check if the transcode output already exists in S3."""
    try:
        s3.head_object(Bucket=BUCKET, Key=output_key)
        return True
    except s3.exceptions.ClientError:
        return False


def launch_fargate_task(job_id, step_id, shot_name, output_key):
    """Register ECS task definition and run on Fargate."""
    image_uri = f"{ACCOUNT_ID}.dkr.ecr.{REGION}.amazonaws.com/{ECR_REPO}:latest"
    family = f"dt-{shot_name[:30].lower().replace('_', '-').replace(' ', '-')}"

    env_vars = {
        "BUCKET":             BUCKET,
        "FARM_ID":            FARM_ID,
        "QUEUE_ID":           QUEUE_ID,
        "JOB_ID":             job_id,
        "STEP_ID":            step_id,
        "MODE":               MODE,
        "FPS":                FPS,
        "OUTPUT_KEY":         output_key,
        "AWS_DEFAULT_REGION": REGION,
        "PREFETCH":           "8",
    }

    task_def = {
        "family": family,
        "networkMode": "awsvpc",
        "requiresCompatibilities": ["FARGATE"],
        "cpu": "4096",
        "memory": "16384",
        "ephemeralStorage": {"sizeInGiB": 200},
        "executionRoleArn": EXEC_ROLE,
        "taskRoleArn": TASK_ROLE,
        "containerDefinitions": [{
            "name": "transcoder",
            "image": image_uri,
            "essential": True,
            "environment": [{"name": k, "value": v} for k, v in env_vars.items()],
            "logConfiguration": {
                "logDriver": "awslogs",
                "options": {
                    "awslogs-group":         LOG_GROUP,
                    "awslogs-region":        REGION,
                    "awslogs-stream-prefix": "transcode",
                    "awslogs-create-group":  "true",
                },
            },
        }],
    }

    arn = ecs.register_task_definition(**task_def)["taskDefinition"]["taskDefinitionArn"]
    result = ecs.run_task(
        cluster=ECS_CLUSTER,
        taskDefinition=arn,
        launchType="FARGATE",
        networkConfiguration={
            "awsvpcConfiguration": {
                "subnets":        [SUBNET_ID],
                "securityGroups": [SG_ID],
                "assignPublicIp": "ENABLED",
            }
        },
    )

    failures = result.get("failures", [])
    if failures:
        raise RuntimeError(f"Fargate task launch failed: {failures}")

    task_arn = result["tasks"][0]["taskArn"]
    return task_arn.split("/")[-1]
