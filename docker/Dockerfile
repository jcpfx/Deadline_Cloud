FROM python:3.11-slim

# FFmpeg with EXR support (openexr is included in the ffmpeg build)
RUN apt-get update && apt-get install -y --no-install-recommends \
    ffmpeg \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir boto3

WORKDIR /app
COPY transcode.py .

# Fargate will inject AWS credentials via task IAM role — no keys needed
ENTRYPOINT ["python", "transcode.py"]
