# deadline-transcode-cli

Single Python script to launch Deadline Cloud EXR sequences → ProRes/H264
via Fargate. No PowerShell, no broken JSON generation.

## Setup

```bash
pip install boto3
aws configure   # us-east-1, your creds
```

The Docker image must already be built and pushed to ECR. If you need to
rebuild it, the Dockerfile and transcode.py live in the `docker/` folder
of the parent project.

## Usage

Eric pasted these instructions:
python transcode_launch.py  --job job-2b6b744185a34053a361b82faf6e1f8b --auto --download --download-dir "D:\CleanPlate VFX\Projects\Dolly\output"


### Single step
```bash
python transcode_launch.py \
    --job job-f908dc11853143cda26c8bdaf882cde5 \
    --step step-3f4bb72434364309bd22c21d9e6a2591 \
    --mode prores
```

### Multiple steps in parallel (output names auto-detected from manifests)
```bash
python transcode_launch.py \
    --job job-f3c7488ad28c4d7b8b73f63d8dc69f78 \
    --steps step-172950b26bb0497eb8380c56e9dd0256 \
            step-cdb7062ea5794dc3a869e99ced558e01 \
            step-c5002deb5e6940a2b2c7a3c68e748570 \
    --mode prores \
    --watch
```

### Dry run (see what would launch without launching)
```bash
python transcode_launch.py \
    --job job-abc123 \
    --steps step-111 step-222 \
    --dry-run
```

## Options

| Flag | Default | Description |
|------|---------|-------------|
| `--job` | required | Deadline job ID |
| `--step` | — | Single step ID |
| `--steps` | — | Multiple step IDs |
| `--output` | auto | S3 output key (single step only) |
| `--mode` | `prores` | `prores` or `h264` |
| `--fps` | `24000/1001` | Frame rate (23.976) |
| `--watch` | off | Tail logs until all tasks finish |
| `--dry-run` | off | Print config without launching |

## Output location

All outputs land in `s3://cleanplatefx-bucket-1419213583/transcode-output/`
with auto-generated names like `VANITY_CENTER_comp_v005_prores.mov`.

## Download when done

```powershell
aws s3 cp s3://cleanplatefx-bucket-1419213583/transcode-output/SHOT_prores.mov D:\out\SHOT_prores.mov
```

## Changing defaults

Edit the `DEFAULTS` dict at the top of `transcode_launch.py` if your
farm ID, queue ID, bucket, or account ID changes.

## How it works

1. Reads the first manifest of each step to auto-detect the shot name
2. Registers a new ECS task definition per step (family name derived from shot)
3. Launches all tasks simultaneously on Fargate
4. Each container: downloads all EXR blobs → runs FFmpeg → uploads MOV/MP4 to S3
5. Optionally tails CloudWatch logs until `[done]`


python transcode_launch.py --job job-1dd7bcc417dc42ba877690000e2a15f5