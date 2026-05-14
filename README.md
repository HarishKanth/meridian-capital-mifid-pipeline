# Meridian Capital — MiFID II Inducements Pipeline

Consolidates Salesforce CRM, SAP Concur, and internal adviser registry exports
into a single audit-defensible adviser-level inducements summary for quarterly
MiFID II regulatory disclosure.

---

## Project Structure

```
.
├── pipeline.py                   # Main pipeline (5 stages)
├── approach.md                   # Approach document
├── requirements.txt
├── Dockerfile
├── docker-compose.yml
├── adviser_registry.csv          # Source: internal registry
├── engagements.csv               # Source: Salesforce CRM export
├── claims.csv                    # Source: SAP Concur export
├── output/                       # Generated on run
│   ├── adviser_inducements_summary.csv
│   ├── quarantine_claims.csv
│   ├── reconciliation_report.csv
│   ├── pipeline_run_log.txt
│   └── run_manifest.txt
├── aws_deploy/
│   ├── lambda_handler.py         # AWS Lambda entry point
│   └── glue_job.py               # AWS Glue job (production scale)
└── tests/
    └── test_pipeline.py          # Full test suite
```

---

## Local — Plain Python

### Prerequisites
- Python 3.11+

### Setup and run

```bash
# 1. Clone / unzip the project
cd "DE Finserv Use Case - MERIDIAN CAPITAL_DE"

# 2. Create virtual environment
python -m venv .venv

# Windows
.venv\Scripts\activate

# macOS / Linux
source .venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Run the pipeline
python pipeline.py

# 5. Inspect outputs
ls output/
```

### Run tests

```bash
pytest tests/ -v --tb=short
```

### Run tests with coverage

```bash
pytest tests/ -v --cov=pipeline --cov-report=term-missing
```

### Expected output

```
output/adviser_inducements_summary.csv   25 adviser rows
output/quarantine_claims.csv             3 unattributable claims
output/reconciliation_report.csv         35 engagement rows
output/pipeline_run_log.txt              full audit trail
output/run_manifest.txt                  run metadata + hashes
```

---

## Local — Docker

```bash
# Build and run (outputs land in ./output on your host)
docker-compose up --build

# Or with plain Docker
docker build -t meridian-pipeline .
docker run --rm -v "$(pwd)/output:/app/output" meridian-pipeline
```

---

## AWS — Lambda (prototype / on-demand)

### Architecture

```
S3 input/  ──PutObject event──▶  Lambda  ──▶  S3 output/
```

### One-time setup

```bash
# 1. Create S3 bucket
aws s3 mb s3://meridian-mifid-pipeline

# 2. Upload source CSVs
aws s3 cp adviser_registry.csv s3://meridian-mifid-pipeline/input/
aws s3 cp engagements.csv      s3://meridian-mifid-pipeline/input/
aws s3 cp claims.csv           s3://meridian-mifid-pipeline/input/

# 3. Package Lambda (pipeline.py must be in the zip)
zip lambda.zip pipeline.py aws_deploy/lambda_handler.py requirements.txt

# 4. Create Lambda function
aws lambda create-function \
  --function-name meridian-mifid-pipeline \
  --runtime python3.11 \
  --role arn:aws:iam::YOUR_ACCOUNT_ID:role/lambda-s3-role \
  --handler aws_deploy/lambda_handler.handler \
  --zip-file fileb://lambda.zip \
  --timeout 120 \
  --memory-size 512 \
  --environment "Variables={INPUT_BUCKET=meridian-mifid-pipeline,INPUT_PREFIX=input/,OUTPUT_PREFIX=output/}"

# 5. Install pandas layer (Lambda doesn't include pandas)
# Option A: Use a public pandas layer (AWSDataWrangler-Python311)
aws lambda update-function-configuration \
  --function-name meridian-mifid-pipeline \
  --layers arn:aws:lambda:eu-west-1:336392948345:layer:AWSSDKPandas-Python311:1

# 6. Invoke manually to test
aws lambda invoke \
  --function-name meridian-mifid-pipeline \
  --payload '{}' \
  response.json
cat response.json

# 7. Download outputs
aws s3 sync s3://meridian-mifid-pipeline/output/ ./output/
```

### IAM role required permissions

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::meridian-mifid-pipeline/input/*"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject"],
      "Resource": "arn:aws:s3:::meridian-mifid-pipeline/output/*"
    },
    {
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup","logs:CreateLogStream","logs:PutLogEvents"],
      "Resource": "arn:aws:logs:*:*:*"
    }
  ]
}
```

### Schedule quarterly runs (EventBridge)

```bash
# Run at 08:00 UTC on the first day of each quarter
aws events put-rule \
  --name meridian-quarterly-pipeline \
  --schedule-expression "cron(0 8 1 1,4,7,10 ? *)" \
  --state ENABLED

aws events put-targets \
  --rule meridian-quarterly-pipeline \
  --targets "Id=1,Arn=arn:aws:lambda:eu-west-1:YOUR_ACCOUNT_ID:function:meridian-mifid-pipeline"
```

---

## AWS — Glue (production / large scale)

Use Glue for production runs with 2,000+ engagements or when you need
Spark-based processing and AWS-managed job retries.

```bash
# 1. Upload scripts to S3
aws s3 cp pipeline.py          s3://meridian-mifid-pipeline/scripts/pipeline.py
aws s3 cp aws_deploy/glue_job.py s3://meridian-mifid-pipeline/scripts/glue_job.py

# 2. Create Glue job (Python Shell — no Spark cluster needed at this data size)
aws glue create-job \
  --name meridian-mifid-pipeline \
  --role AWSGlueServiceRole \
  --command "Name=pythonshell,ScriptLocation=s3://meridian-mifid-pipeline/scripts/glue_job.py,PythonVersion=3.9" \
  --default-arguments '{
    "--INPUT_BUCKET":   "meridian-mifid-pipeline",
    "--INPUT_PREFIX":   "input/",
    "--OUTPUT_PREFIX":  "output/",
    "--extra-py-files": "s3://meridian-mifid-pipeline/scripts/pipeline.py",
    "--job-language":   "python"
  }' \
  --max-capacity 0.0625

# 3. Start a run
aws glue start-job-run --job-name meridian-mifid-pipeline

# 4. Check status
aws glue get-job-runs --job-name meridian-mifid-pipeline --query 'JobRuns[0].JobRunState'

# 5. Download outputs
aws s3 sync s3://meridian-mifid-pipeline/output/ ./output/
```

---

## Test Suite

### What's Covered

The test suite in `tests/test_pipeline.py` contains **50+ tests** across 10 test classes, covering every stage of the pipeline and every edge case in the data.

| Test Class | What It Tests |
|---|---|
| `TestAdviserIdNormalization` | Deterministic `A-00001 → ADV-001` mapping, leading zeros, bad format handling |
| `TestRowTypeSeparation` | LINE_ITEM vs QUARTERLY_SETTLEMENT split — QS never bleeds into line items |
| `TestGhostEngagements` | Claims referencing non-existent engagement IDs — flagged, not dropped |
| `TestGhostAdvisers` | Claims with unregistered adviser refs — quarantined with `UNREGISTERED_ADVISER_REF` |
| `TestLateSubmissions` | 14-day threshold boundary, late claims included in totals but flagged |
| `TestReconciliation` | CRM vs Concur delta logic, £50 threshold, configurable threshold, zero-claim engagement |
| `TestQuarterlySettlements` | QS excluded from totals, adviser flagged `QUARTERLY_SETTLEMENT_PRESENT` |
| `TestAggregation` | All four MiFID II categories, multi-engagement summing, zero-claim advisers, unknown categories |
| `TestOutputFlags` | All five flag types, pipe-separated multi-flag, clean adviser has empty flags |
| `TestSchemaValidation` | Missing columns fail loudly, missing source file raises `FileNotFoundError` |
| `TestFullPipelineIntegration` | End-to-end against real CSVs — 25 rows, correct amounts, quarantine count, manifest written |
| `TestHelpers` | `_append_flag` deduplication, `_two_dp` rounding |

### Run All Tests

```bash
pytest tests/ -v --tb=short
```

### Run With Coverage

```bash
pytest tests/ -v --cov=pipeline --cov-report=term-missing
```

### Run a Specific Class

```bash
pytest tests/test_pipeline.py::TestReconciliation -v
pytest tests/test_pipeline.py::TestFullPipelineIntegration -v
```

### Key Edge Cases Explicitly Tested

| Edge Case | Test |
|---|---|
| TRAINING_CPD absent from data → output £0.00, no crash | `test_training_cpd_zero_when_no_records` |
| Adviser in registry with zero claims → still appears in output | `test_adviser_with_no_claims_has_zero_expenses` |
| Claim exactly at late threshold (14 days) → not flagged | `test_claim_exactly_at_threshold_not_flagged` |
| Claim one day over threshold (15 days) → flagged | `test_claim_one_day_over_threshold_is_flagged` |
| Late claim still included in totals (not excluded) | `test_late_claim_still_included_in_clean` |
| All 3 ghost advisers quarantined, total = £835 | `test_three_ghost_adviser_claims_quarantined` |
| QS amounts never reach aggregation | `test_qs_amounts_not_included_in_line_item_totals` |
| CRM/Concur reconciliation threshold is configurable | `test_reconciliation_threshold_is_configurable` |
| Engagement with zero Concur claims → delta = full CRM amount | `test_engagement_with_no_claims_shows_full_crm_as_delta` |
| Unknown future claim category → skipped without crash | `test_unknown_claim_category_not_crash` |
| Adviser with two engagements → fees correctly summed | `test_multiple_engagements_for_same_adviser_summed` |
| Orphan claim on unknown engagement → doesn't crash on date diff | `test_claim_with_no_matching_engagement_date_not_crash` |
| Multiple flags → pipe-separated, no duplicates | `test_multiple_flags_pipe_separated` |

---

## Output Column Reference

| Column | Description |
|---|---|
| `adviser_id` | Registry identifier (ADV-001 … ADV-025) |
| `full_name` | Adviser full name |
| `firm_name` | Affiliated firm |
| `country` | ISO country code |
| `advisory_fees_gbp` | Sum of agreed_fee_gbp from all engagements (CRM source) |
| `hospitality_gbp` | Sum of HOSPITALITY claims (Concur source) |
| `travel_accommodation_gbp` | Sum of TRAVEL + ACCOMMODATION claims (Concur source) |
| `training_cpd_gbp` | Sum of TRAINING_CPD claims (Concur source; £0 if none) |
| `total_disclosed_inducement_gbp` | Sum of all four categories |
| `inducement_disclosure_required` | Always TRUE for all advisers in this extract |
| `data_quality_flags` | Pipe-separated flags; blank = clean record |

## Data Quality Flag Reference

| Flag | Meaning | Action Required |
|---|---|---|
| `CLAIM_CRM_MISMATCH` | Concur claim total vs CRM recorded total > £50 for an engagement | Compliance review |
| `ORPHAN_CLAIM_NO_ENGAGEMENT` | Claim references engagement not in Salesforce extract | Salesforce data team |
| `QUARTERLY_SETTLEMENT_PRESENT` | Adviser has QS records excluded from totals | Finance sign-off |
| `LATE_SUBMISSION` | Claim submitted > 14 days after engagement date | Distribution manager |
| `UNREGISTERED_ADVISER_REF` | Claim adviser ID not in registry — claim quarantined | Registry data team |
