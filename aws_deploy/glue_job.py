"""
AWS Glue Job — Meridian Capital MiFID II Pipeline
==================================================
Use this for production-scale runs (2,000+ engagements).
Reads source CSVs from S3, writes outputs back to S3.

Glue job parameters (set in Glue console):
  --INPUT_BUCKET   meridian-mifid-pipeline
  --INPUT_PREFIX   input/
  --OUTPUT_PREFIX  output/
  --JOB_NAME       meridian-mifid-pipeline

Deploy:
  aws glue create-job \
    --name meridian-mifid-pipeline \
    --role AWSGlueServiceRole \
    --command Name=pythonshell,ScriptLocation=s3://your-bucket/scripts/glue_job.py,PythonVersion=3.9 \
    --default-arguments '{"--INPUT_BUCKET":"meridian-mifid-pipeline","--INPUT_PREFIX":"input/","--OUTPUT_PREFIX":"output/"}'
"""

import sys
from awsglue.utils import getResolvedOptions
from pathlib import Path
import tempfile
import boto3

args = getResolvedOptions(sys.argv, ["INPUT_BUCKET", "INPUT_PREFIX", "OUTPUT_PREFIX", "JOB_NAME"])

bucket        = args["INPUT_BUCKET"]
input_prefix  = args["INPUT_PREFIX"]
output_prefix = args["OUTPUT_PREFIX"]

REQUIRED_FILES = ["adviser_registry.csv", "engagements.csv", "claims.csv"]

s3 = boto3.client("s3")

with tempfile.TemporaryDirectory() as tmp:
    tmp_path = Path(tmp)

    for fname in REQUIRED_FILES:
        s3.download_file(bucket, f"{input_prefix}{fname}", str(tmp_path / fname))

    # Import pipeline and override paths
    sys.path.insert(0, "/tmp")
    s3.download_file(bucket, "scripts/pipeline.py", "/tmp/pipeline.py")

    import pipeline as p
    p.DATA_DIR   = tmp_path
    p.OUTPUT_DIR = tmp_path / "output"
    p.OUTPUT_DIR.mkdir(exist_ok=True)
    for name in p.SOURCE_FILES:
        p.SOURCE_FILES[name] = tmp_path / p.SOURCE_FILES[name].name

    p.run_pipeline()

    for out_file in p.OUTPUT_DIR.iterdir():
        s3.upload_file(str(out_file), bucket, f"{output_prefix}{out_file.name}")

print("Glue job complete.")
