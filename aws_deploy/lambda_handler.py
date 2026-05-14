"""
AWS Lambda handler — Meridian Capital MiFID II Pipeline
========================================================
Triggered by S3 PutObject event when all three source CSVs land in the
input prefix. Downloads source files, runs the pipeline, uploads outputs.

Trigger configuration (EventBridge or S3 notification):
  Bucket:  meridian-mifid-pipeline
  Prefix:  input/
  Events:  s3:ObjectCreated:*

Environment variables (set in Lambda console or CDK):
  INPUT_BUCKET   — S3 bucket for source CSVs
  INPUT_PREFIX   — S3 prefix (default: input/)
  OUTPUT_PREFIX  — S3 prefix for outputs (default: output/)
"""

import os
import json
import logging
import tempfile
from pathlib import Path

import boto3

log = logging.getLogger()
log.setLevel(logging.INFO)

REQUIRED_FILES = ["adviser_registry.csv", "engagements.csv", "claims.csv"]


def handler(event, context):
    bucket       = os.environ["INPUT_BUCKET"]
    input_prefix  = os.environ.get("INPUT_PREFIX", "input/")
    output_prefix = os.environ.get("OUTPUT_PREFIX", "output/")

    s3 = boto3.client("s3")

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)

        # Download source files
        for fname in REQUIRED_FILES:
            s3_key = f"{input_prefix}{fname}"
            local  = tmp_path / fname
            log.info("Downloading s3://%s/%s", bucket, s3_key)
            s3.download_file(bucket, s3_key, str(local))

        # Patch pipeline paths and run
        import sys
        sys.path.insert(0, str(Path(__file__).parent))
        import pipeline as p

        p.DATA_DIR   = tmp_path
        p.OUTPUT_DIR = tmp_path / "output"
        p.OUTPUT_DIR.mkdir(exist_ok=True)

        for name, _ in p.SOURCE_FILES.items():
            p.SOURCE_FILES[name] = tmp_path / p.SOURCE_FILES[name].name

        p.run_pipeline()

        # Upload outputs
        for out_file in p.OUTPUT_DIR.iterdir():
            s3_key = f"{output_prefix}{out_file.name}"
            log.info("Uploading %s → s3://%s/%s", out_file.name, bucket, s3_key)
            s3.upload_file(str(out_file), bucket, s3_key)

    return {"statusCode": 200, "body": json.dumps("Pipeline complete")}
