# Meridian Capital — MiFID II Inducements Pipeline
## Approach Document

**Candidate:** Data Engineering Assessment  
**Date:** 2025-Q2  
**Scope:** Quarterly adviser inducements disclosure — prototype pipeline

---

## 1. Business Problem

Meridian Capital distributes UCITS funds across four European markets through independent financial advisers (IFAs). Each engagement — roadshow, advisory panel, due diligence session, conference — generates a transfer of value (fees, hospitality, travel) that MiFID II requires to be disclosed per adviser, per category, per quarter.

Today, that disclosure is produced manually by joining three disconnected systems in a spreadsheet. The process takes two weeks and consistently generates audit findings — most recently, six advisers where the CRM amount and the expense system amount did not agree.

**The pipeline's primary obligation is not aggregation. It is to produce a number that can survive a regulatory audit.**

That means: every figure must be traceable to a source row, every unresolvable record must be explicitly surfaced (not silently dropped), and any discrepancy between systems must be flagged rather than silently resolved.

---

## 2. Key Tensions I Identified

Before writing any code, I read the source data and identified five tensions that drive every design decision:

| Tension | Manifestation in Data |
|---|---|
| **CRM planned vs Concur actuals** | `crm_recorded_total_gbp` in Salesforce includes the advisory fee. Concur captures only expense reimbursements. Delta is structural, not a bug — but must be surfaced. |
| **Cross-system identifier mismatch** | Registry uses `ADV-001`. Claims use `A-00001`. Not obvious without inspection; must be solved deterministically, not by fuzzy name matching. |
| **Ghost engagements in claims** | CLM-080, CLM-081, CLM-082 reference ENG-036, ENG-037, ENG-038 — none of which exist in the Salesforce extract. These represent £840 that cannot be traced to an engagement. |
| **Ghost advisers in claims** | CLM-083/084/085 reference A-00026, A-00027, A-00028 — not in the registry. These claims cannot be attributed to a known adviser. |
| **Quarterly settlement mechanics** | 10 QS records exist in Concur, submitted by "Finance Team" with no engagement reference. Including them risks double-counting the fee component already captured in `agreed_fee_gbp`. |

---

## 3. Technical Approach

### 3.1 What I Built

A five-stage Python pipeline (pandas) that processes the three CSV exports into:

- `adviser_inducements_summary.csv` — 25 adviser rows, MiFID II categories, quality flags
- `quarantine_claims.csv` — claims that cannot be attributed to a known adviser
- `reconciliation_report.csv` — per-engagement CRM vs Concur delta
- `pipeline_run_log.txt` — full audit trail of every decision made during the run

### 3.2 Pipeline Stages

**Stage 1 — Ingestion & Schema Validation**

Assert required columns exist before processing begins. If a column is missing, the pipeline fails loudly with a clear error — it does not attempt to continue with partial data. This protects against silent failures when Salesforce or Concur change their export schema.

Also: log SHA-256 of each source file and row counts at load time. If a file is truncated or re-processed with different data, the manifest records it.

**Stage 2 — Standardization**

The most structurally important step: map Concur's `A-00001` format to the registry's `ADV-001` format. I do this deterministically by extracting the numeric component and reformatting — not by name matching, which would be fragile.

Critically: I separate `LINE_ITEM` rows from `QUARTERLY_SETTLEMENT` rows at this stage. These two pools are never mixed downstream.

**Stage 3 — Validation & Reconciliation**

Four explicit checks before any money is aggregated:

1. **Ghost engagements** — claims referencing engagement IDs not in the Salesforce extract. Flagged `ORPHAN_CLAIM_NO_ENGAGEMENT`. Kept in totals (exclusion risks under-disclosure).

2. **Ghost advisers** — claims referencing adviser IDs not resolvable to the registry. Flagged `UNREGISTERED_ADVISER_REF`. Quarantined — cannot be attributed, must not disappear.

3. **Late submissions** — claims submitted > 14 days after engagement date. Flagged `LATE_SUBMISSION`. Included in totals (timeliness is a process issue, not a validity issue).

4. **CRM vs Concur reconciliation** — for every engagement, compare `crm_recorded_total_gbp` (Salesforce) against the sum of actual Concur claims. Delta > £50 is flagged `CLAIM_CRM_MISMATCH` on the adviser's output row.

On the structural reconciliation gap: the CRM records the total inducement including the advisory fee. Concur records only expense reimbursements. The consistent delta of approximately `agreed_fee_gbp` per engagement is architecturally explained — the fee is captured separately via `agreed_fee_gbp` in the advisory_fees column. I log this explanation explicitly in the audit trail and still flag every case so compliance can confirm it individually.

**Stage 4 — Aggregation**

Only after all validation. Sources per MiFID II category:

| Category | Source | Rationale |
|---|---|---|
| Advisory & speaking fees | `engagements.agreed_fee_gbp` | CRM is the contractual record for fees |
| Hospitality | Concur HOSPITALITY claims | Concur is the system of record for actuals |
| Travel & accommodation | Concur TRAVEL + ACCOMMODATION claims | Combined per MiFID II disclosure category |
| Training & CPD | Concur TRAINING_CPD claims | Zero records in current extract — outputs £0.00, no special-casing |

Internal lineage is preserved in memory: for each adviser, the pipeline retains the list of contributing `claim_id`s and `engagement_id`s. This is not exposed in the output CSV but is available for audit trace if compliance challenges a specific figure.

**Stage 5 — Output Generation**

Writes all four output files plus a run manifest. The manifest records source file hashes, row counts, total disclosed amount, and flagged adviser count — making every pipeline run independently reproducible and auditable.

### 3.3 Quarterly Settlement Decision

**Position: exclude from inducement totals, flag for Finance sign-off.**

Rationale: The 10 QS records are submitted by "Finance Team" (not distribution managers), reference no specific engagement, and their amounts (£550–£900) overlap with the `agreed_fee_gbp` range for corresponding advisers. Including them in the inducement total would double-count the fee component already captured via `advisory_fees_gbp`. The Finance Controller confirmed Concur is the system of record for actuals — but these records are payment processing mechanics, not inducement events. Any adviser with a QS record receives the flag `QUARTERLY_SETTLEMENT_PRESENT` on their output row, requiring explicit Finance sign-off before the disclosure is submitted.

---

## 4. Assumptions

1. **Adviser ID mapping is deterministic**: The numeric component of `A-00001` maps directly to `ADV-001`. If this assumption breaks (e.g., Concur re-sequences IDs), the pipeline will quarantine the unresolvable claims rather than guess.

2. **`agreed_fee_gbp` is the authoritative fee**: Per the Finance Controller's instruction that Concur is the system of record for actuals, but advisory fees are contractual and therefore taken from the CRM's `agreed_fee_gbp`, not from the Concur `crm_recorded_total_gbp`.

3. **All engagements in the extract have status "Completed"**: The pipeline handles the cancelled-engagement case in the reconciliation check — claims on a cancelled engagement would appear as `CLAIM_CRM_MISMATCH` since their `crm_recorded_total_gbp` would be zero or absent. A future version should add an explicit `CLAIMS_ON_CANCELLED_ENGAGEMENT` flag.

4. **The reporting period is Q1 2025** (engagement dates 2025-01-10 to 2025-04-30). The pipeline does not hard-code this; it processes whatever is in the extract.

5. **£50 reconciliation threshold**: Accommodates minor rounding differences between systems. This is a configurable constant.

---

## 5. Principal-Level Design Decisions

These are decisions that separate a pipeline script from a governed processing system.

### 5.1 Idempotency Guarantee

Re-running the pipeline against identical source files produces byte-identical output. This is enforced three ways:
- Stable sort (`mergesort`, deterministic for equal keys) on all output files before writing
- Stable monetary formatting (`1234.50` not `1234.5`) via forced 2 decimal place serialization
- Stable flag ordering via `FLAG_PRIORITY` list — flags are always written in the same order regardless of validation execution sequence

This matters because regulators may re-request the Q1 disclosure weeks after it was generated. The pipeline must produce the same document.

### 5.2 Duplicate Handling

Duplicates are a financial overstatement risk, not just a data quality issue.

| Duplicate type | Severity | Action |
|---|---|---|
| `duplicate adviser_id` in registry | BLOCKING | Pipeline stops — corrupt master data |
| `duplicate engagement_id` | BLOCKING | Pipeline stops — advisory fee double-counting |
| `duplicate claim_id` | CRITICAL | Deduplicated (keep first); all occurrences logged |

### 5.3 Malformed Financial Data Policy

A malformed `amount_gbp` is not the same as £0. Silently converting `NULL` or `"N/A"` to zero would understate the disclosure. Policy: quarantine malformed monetary rows with `MALFORMED_AMOUNT` flag. Never zero them.

### 5.4 Severity Model

All issues are classified:

| Severity | Meaning | Example |
|---|---|---|
| `BLOCKING` | Pipeline must not produce output | Missing source file, duplicate adviser IDs |
| `CRITICAL` | Output produced; compliance must act before filing | Ghost advisers, malformed amounts, cancelled engagement claims |
| `WARNING` | Included in totals; flagged for review | CRM mismatch, late submissions |
| `INFO` | Informational | Category absent from extract |

### 5.5 Policy Externalisation

All threshold values live in `POLICY`:

```python
POLICY = {
    "reconciliation_threshold_gbp": Decimal("50.00"),
    "late_submission_days": 14,
    "cancelled_statuses": {"Cancelled", "CANCELLED"},
    "null_amount_action": "quarantine",
}
```

A compliance officer or regulator can request a threshold change without touching pipeline logic.

### 5.6 Audit Lineage Persistence

Two lineage files are written alongside the summary:
- `lineage_claims.csv` — maps every `claim_id` to `adviser_id`, category, amount
- `lineage_engagements.csv` — maps every `engagement_id` to `adviser_id`, fee

If compliance challenges a specific adviser's total, every pound can be traced to a source row without re-running the pipeline.

### 5.7 Replay Identity

Every run is stamped with:
- `run_id` (UUID) — unique per execution
- `pipeline_version` — code version that generated the output
- SHA-256 of each source file — proves exactly which data was used

The run manifest enables: "Q1 disclosure was generated by pipeline v1.0.0 against source hashes X/Y/Z." This is what a regulator needs to accept a re-submission.

### 5.8 Data Drift Observability

`pipeline_metrics.json` records:
- `quarantine_rate_pct` — if this rises quarter-over-quarter, a source system has degraded
- `flagged_adviser_count` — compliance workload indicator
- `issue_counts` by severity — structured health signal, not just logs

### 5.9 Cancellation Policy

Claims on cancelled engagements are quarantined with `CLAIMS_ON_CANCELLED_ENGAGEMENT`. The current extract has no cancelled engagements — the check is implemented and tested against the empty case.

### 5.10 Column Alias Handling

`COLUMN_ALIASES` maps known upstream naming variations (e.g. `advisor_id` → `adviser_id`) before required-column validation. New aliases can be added without changing pipeline logic.

---

## 6. What I Deferred (and Why)

| Deferred Item | Reason | Production Approach |
|---|---|---|
| Explicit `CLAIMS_ON_CANCELLED_ENGAGEMENT` flag | No cancelled engagements in extract | Add `status != 'Completed'` check in Stage 3 |
| De-duplication of claims | No duplicate `claim_id`s detected | Add `assert claims['claim_id'].is_unique` in Stage 1 |
| Multi-currency support | All amounts in GBP | Add FX rate table lookup in Stage 2 standardization |
| Full lineage table output | Time constraint | Lineage is computed in memory; trivial to write to CSV |

---

## 6. How I Used AI

I used Claude Code throughout this assessment. Specifically:

- **Exploration**: Asked Claude to read all source files and identify schema mismatches before writing any code
- **Code generation**: Prompted for each stage individually, then reviewed and modified — particularly the reconciliation logic (Stage 3) and the quarterly settlement decision
- **What I changed**: The initial generated code used fuzzy name matching for adviser ID resolution. I replaced it with deterministic numeric extraction because name matching would fail on any name discrepancy between systems
- **What I accepted**: The five-stage structure, the flag naming conventions, and the quarantine approach for unregistered advisers

---

## 7. Production Architecture (CTO Question)

The prototype uses CSV exports. For quarterly production:

```
Salesforce  ──webhook──▶  raw.engagements  (partitioned by load_ts)
SAP Concur  ──webhook──▶  raw.claims       (append-only, partitioned by load_ts)
Registry    ──nightly──▶  dim.advisers     (slowly changing dimension, Type 2)

                                ▼
                    staging.engagement_claims  (validated, reconciled)
                                ▼
                    mart.adviser_inducements   (adviser-level, current quarter)
                                ▼
                    compliance_export          (quarterly snapshot, immutable)
```

**Idempotency**: Each run is keyed on `(engagement_id, claim_id, load_ts)`. Re-running against the same source data produces identical output.

**Late arrivals**: Concur claims append to `raw.claims` with their `load_ts`. The mart re-aggregates the affected adviser's row when a late claim arrives — no full reprocess needed.

**Schema evolution**: The `REQUIRED_COLUMNS` check in Stage 1 isolates the pipeline from upstream additions. Removals fail loudly, which is intentional — a missing column should not silently produce zeroes.

**Lineage**: Every output row carries `contributing_claim_ids` and `contributing_engagement_ids` in the lineage table. Compliance can challenge any figure and trace it to a specific Concur claim row.

**Scale**: 35 engagements today → 2,000 per quarter across 30 countries. The aggregation logic is identical; only the infrastructure changes (Spark or BigQuery instead of pandas, S3 instead of local filesystem).
