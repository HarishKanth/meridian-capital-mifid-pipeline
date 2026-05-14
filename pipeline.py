"""
Meridian Capital Management — MiFID II Adviser Inducements Disclosure Pipeline
===============================================================================
Consolidates three source systems into a single audit-defensible adviser-level
inducements summary for quarterly regulatory disclosure.

Sources:
  adviser_registry.csv  — internal adviser master (25 records)
  engagements.csv       — Salesforce CRM export (35 completed engagements)
  claims.csv            — SAP Concur expense claims (85 line items + 10 QS records)

Outputs (all in output/):
  adviser_inducements_summary.csv   — 25 adviser rows, MiFID II categories, quality flags
  quarantine_claims.csv             — claims that cannot be attributed
  reconciliation_report.csv         — per-engagement CRM vs Concur delta
  lineage_claims.csv                — every claim_id → adviser_id link for audit trace
  lineage_engagements.csv           — every engagement_id → adviser_id fee link
  pipeline_metrics.json             — data drift / health observability
  run_manifest.txt                  — source hashes, run ID, pipeline version
  pipeline_run_log.txt              — full decision audit trail
"""

import sys
import json
import uuid
import logging
import hashlib
from enum import Enum
from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP

import pandas as pd

# ---------------------------------------------------------------------------
# Version
# ---------------------------------------------------------------------------

PIPELINE_VERSION = "1.0.0"

# ---------------------------------------------------------------------------
# Severity model — classifies issues so downstream consumers know how to act
# ---------------------------------------------------------------------------

class Severity(Enum):
    BLOCKING  = "BLOCKING"   # pipeline must not produce output
    CRITICAL  = "CRITICAL"   # output produced but compliance must act before filing
    WARNING   = "WARNING"    # included in totals; flagged for review
    INFO      = "INFO"       # informational only


ISSUE_SEVERITY = {
    "MISSING_REQUIRED_COLUMN":          Severity.BLOCKING,
    "MISSING_SOURCE_FILE":              Severity.BLOCKING,
    "DUPLICATE_ADVISER_ID":             Severity.BLOCKING,
    "DUPLICATE_ENGAGEMENT_ID":          Severity.BLOCKING,
    "DUPLICATE_CLAIM_ID":               Severity.CRITICAL,
    "MALFORMED_ADVISER_REF":            Severity.CRITICAL,
    "UNREGISTERED_ADVISER_REF":         Severity.CRITICAL,
    "CLAIMS_ON_CANCELLED_ENGAGEMENT":   Severity.CRITICAL,
    "ORPHAN_CLAIM_NO_ENGAGEMENT":       Severity.WARNING,
    "CLAIM_CRM_MISMATCH":               Severity.WARNING,
    "QUARTERLY_SETTLEMENT_PRESENT":     Severity.WARNING,
    "MALFORMED_AMOUNT":                 Severity.CRITICAL,
    "LATE_SUBMISSION":                  Severity.WARNING,
}

# Stable flag ordering for deterministic output (lower index = higher priority)
FLAG_PRIORITY = [
    "DUPLICATE_CLAIM_ID",
    "MALFORMED_AMOUNT",
    "MALFORMED_ADVISER_REF",
    "UNREGISTERED_ADVISER_REF",
    "CLAIMS_ON_CANCELLED_ENGAGEMENT",
    "ORPHAN_CLAIM_NO_ENGAGEMENT",
    "CLAIM_CRM_MISMATCH",
    "QUARTERLY_SETTLEMENT_PRESENT",
    "LATE_SUBMISSION",
]

# ---------------------------------------------------------------------------
# Policy — externalised so regulators/compliance can adjust without code change
# ---------------------------------------------------------------------------

POLICY = {
    "reconciliation_threshold_gbp":  Decimal("50.00"),
    "late_submission_days":          14,
    "cancelled_statuses":            {"Cancelled", "CANCELLED", "cancelled"},
    "null_amount_action":            "quarantine",   # "quarantine" | "zero" (default: quarantine)
}

# ---------------------------------------------------------------------------
# Column aliases — tolerate common upstream naming variations
# ---------------------------------------------------------------------------

COLUMN_ALIASES = {
    "registry": {
        "advisor_id":   "adviser_id",
        "advisorid":    "adviser_id",
        "advisorname":  "full_name",
    },
    "engagements": {
        "advisor_id":         "adviser_id",
        "agreed_fee":         "agreed_fee_gbp",
        "crm_total":          "crm_recorded_total_gbp",
    },
    "claims": {
        "advisor_ref":    "adviser_ref",
        "advisorref":     "adviser_ref",
        "claim_amount":   "amount_gbp",
    },
}

REQUIRED_COLUMNS = {
    "registry": [
        "adviser_id", "full_name", "firm_name", "country",
        "inducement_disclosure_required",
    ],
    "engagements": [
        "engagement_id", "engagement_date", "adviser_id", "adviser_name",
        "agreed_fee_gbp", "crm_recorded_total_gbp", "status",
    ],
    "claims": [
        "claim_id", "engagement_ref", "adviser_ref", "claim_date",
        "claim_category", "amount_gbp", "row_type",
    ],
}

CLAIM_CATEGORY_MAP = {
    "HOSPITALITY":    "hospitality_gbp",
    "TRAVEL":         "travel_accommodation_gbp",
    "ACCOMMODATION":  "travel_accommodation_gbp",
    "TRAINING_CPD":   "training_cpd_gbp",
}

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

BASE_DIR   = Path(__file__).parent
DATA_DIR   = BASE_DIR
OUTPUT_DIR = BASE_DIR / "output"

SOURCE_FILES = {
    "registry":    DATA_DIR / "adviser_registry.csv",
    "engagements": DATA_DIR / "engagements.csv",
    "claims":      DATA_DIR / "claims.csv",
}

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

OUTPUT_DIR.mkdir(exist_ok=True)
log_path = OUTPUT_DIR / "pipeline_run_log.txt"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(log_path, mode="w", encoding="utf-8"),
    ],
)
log = logging.getLogger("meridian_pipeline")

# ---------------------------------------------------------------------------
# Issue tracker — accumulates all issues across the run
# ---------------------------------------------------------------------------

_issues: list[dict] = []

def record_issue(severity: Severity, code: str, detail: str, row_ids: list = None):
    entry = {
        "severity": severity.value,
        "code":     code,
        "detail":   detail,
        "row_ids":  row_ids or [],
    }
    _issues.append(entry)
    level = logging.ERROR if severity in (Severity.BLOCKING, Severity.CRITICAL) else logging.WARNING
    log.log(level, "[%s] %s — %s", severity.value, code, detail)
    if severity == Severity.BLOCKING:
        raise RuntimeError(f"BLOCKING issue: {code} — {detail}")

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _two_dp(value) -> str:
    """Return a string with exactly 2 decimal places for stable serialization."""
    return f"{Decimal(str(value)).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP):.2f}"


def _normalize_adviser_id(raw: str) -> str:
    """Map A-00001 -> ADV-001 deterministically."""
    try:
        num = int(raw.split("-")[1])
        return f"ADV-{num:03d}"
    except (IndexError, ValueError):
        return None  # explicit None = malformed; caller must handle


def _build_flags(flag_list: list[str]) -> str:
    """Return pipe-separated flags in stable priority order, no duplicates."""
    seen   = set(flag_list)
    ordered = [f for f in FLAG_PRIORITY if f in seen]
    # Append any flags not in the priority list (future/unknown) alphabetically
    ordered += sorted(f for f in seen if f not in FLAG_PRIORITY)
    return "|".join(ordered)


def _source_hash(path: Path) -> str:
    h = hashlib.sha256()
    h.update(path.read_bytes())
    return h.hexdigest()[:16]


def _stable_sort(df: pd.DataFrame, by: list[str]) -> pd.DataFrame:
    """Sort with mergesort (stable) and reset index for deterministic output."""
    return df.sort_values(by=by, kind="mergesort").reset_index(drop=True)


# ---------------------------------------------------------------------------
# Stage 1 — Ingestion, Schema Validation & Duplicate Detection
# ---------------------------------------------------------------------------

def stage1_ingest() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    log.info("=" * 70)
    log.info("STAGE 1 — Ingestion, Schema Validation & Duplicate Detection")
    log.info("=" * 70)

    frames = {}
    source_hashes = {}

    for name, path in SOURCE_FILES.items():
        if not path.exists():
            record_issue(Severity.BLOCKING, "MISSING_SOURCE_FILE",
                         f"Required source file not found: {path}")

        df = pd.read_csv(path, dtype=str)
        df.columns = [c.strip().lower() for c in df.columns]

        # Apply column aliases before required-column check
        aliases = COLUMN_ALIASES.get(name, {})
        df = df.rename(columns={k: v for k, v in aliases.items() if k in df.columns})

        required = [c.lower() for c in REQUIRED_COLUMNS[name]]
        missing  = [c for c in required if c not in df.columns]
        if missing:
            record_issue(Severity.BLOCKING, "MISSING_REQUIRED_COLUMN",
                         f"[{name}] Missing columns: {missing}")

        sha = _source_hash(path)
        source_hashes[name] = sha
        log.info("[%s] Loaded %d rows | sha256: %s", name, len(df), sha)
        frames[name] = df

    registry    = frames["registry"]
    engagements = frames["engagements"]
    claims      = frames["claims"]

    # -- Duplicate detection --

    # Registry: duplicate adviser_id = corrupt master data
    dup_reg = registry[registry.duplicated("adviser_id", keep=False)]
    if len(dup_reg):
        record_issue(Severity.BLOCKING, "DUPLICATE_ADVISER_ID",
                     f"Registry has {len(dup_reg)} rows with duplicate adviser_id",
                     dup_reg["adviser_id"].tolist())

    # Engagements: duplicate engagement_id = fee double-counting risk
    dup_eng = engagements[engagements.duplicated("engagement_id", keep=False)]
    if len(dup_eng):
        record_issue(Severity.BLOCKING, "DUPLICATE_ENGAGEMENT_ID",
                     f"Engagements has {len(dup_eng)} rows with duplicate engagement_id",
                     dup_eng["engagement_id"].tolist())

    # Claims: duplicate claim_id = financial overstatement
    dup_clm = claims[claims.duplicated("claim_id", keep=False)]
    if len(dup_clm):
        record_issue(Severity.CRITICAL, "DUPLICATE_CLAIM_ID",
                     f"Claims has {len(dup_clm)} rows with duplicate claim_id — quarantining duplicates",
                     dup_clm["claim_id"].tolist())
        claims = claims[~claims.duplicated("claim_id", keep="first")].copy()
        log.warning("[claims] Duplicate claim_ids removed; kept first occurrence per id")

    # -- Type coercions --
    engagements["agreed_fee_gbp"]         = pd.to_numeric(engagements["agreed_fee_gbp"], errors="coerce")
    engagements["crm_recorded_total_gbp"] = pd.to_numeric(engagements["crm_recorded_total_gbp"], errors="coerce")
    engagements["engagement_date"]        = pd.to_datetime(engagements["engagement_date"], errors="coerce")
    claims["claim_date"]                  = pd.to_datetime(claims["claim_date"], errors="coerce")

    # Malformed monetary values: policy = quarantine, NOT silently zero
    claims["amount_gbp_raw"]  = claims["amount_gbp"]
    claims["amount_gbp"]      = pd.to_numeric(claims["amount_gbp"], errors="coerce")
    malformed_amounts         = claims["amount_gbp"].isna()

    if malformed_amounts.any():
        bad_rows = claims.loc[malformed_amounts, "claim_id"].tolist()
        record_issue(Severity.CRITICAL, "MALFORMED_AMOUNT",
                     f"{malformed_amounts.sum()} claim(s) have non-numeric amount_gbp — quarantined, not zeroed",
                     bad_rows)
        # Flag these rows; stage2 will quarantine them
        claims.loc[malformed_amounts, "_malformed_amount"] = True

    if "_malformed_amount" not in claims.columns:
        claims["_malformed_amount"] = False
    claims["_malformed_amount"] = claims["_malformed_amount"].fillna(False)

    log.info("Stage 1 complete. Registry: %d | Engagements: %d | Claims: %d",
             len(registry), len(engagements), len(claims))

    # Store hashes for replay manifest
    claims.attrs["source_hashes"] = source_hashes
    return registry, engagements, claims


# ---------------------------------------------------------------------------
# Stage 2 — Standardization
# ---------------------------------------------------------------------------

def stage2_standardize(
    registry: pd.DataFrame,
    engagements: pd.DataFrame,
    claims: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:

    log.info("=" * 70)
    log.info("STAGE 2 — Standardization")
    log.info("=" * 70)

    source_hashes = claims.attrs.get("source_hashes", {})

    # Preserve raw frames (immutable source layer)
    raw_registry    = registry.copy(deep=True)   # noqa: F841  (available for debug)
    raw_engagements = engagements.copy(deep=True)  # noqa: F841
    raw_claims      = claims.copy(deep=True)        # noqa: F841

    claims = claims.copy()

    # Normalize adviser IDs in claims
    def _safe_normalize(raw):
        result = _normalize_adviser_id(raw)
        if result is None:
            return None  # malformed — handled below
        return result

    claims["adviser_id_normalized"] = claims["adviser_ref"].apply(_safe_normalize)

    # Malformed adviser ref (cannot parse format at all)
    malformed_ref_mask = claims["adviser_id_normalized"].isna()
    if malformed_ref_mask.any():
        bad = claims.loc[malformed_ref_mask, "claim_id"].tolist()
        record_issue(Severity.CRITICAL, "MALFORMED_ADVISER_REF",
                     f"{malformed_ref_mask.sum()} claim(s) have unparseable adviser_ref — quarantined",
                     bad)
        claims.loc[malformed_ref_mask, "_malformed_amount"] = True  # reuse quarantine flag

    log.info("[claims] adviser_ref normalized to registry format (A-00001 -> ADV-001)")

    # Separate LINE_ITEM from QUARTERLY_SETTLEMENT — never mix these pools
    line_items  = claims[claims["row_type"].str.upper() == "LINE_ITEM"].copy()
    settlements = claims[claims["row_type"].str.upper() == "QUARTERLY_SETTLEMENT"].copy()

    log.info("[claims] Split: %d LINE_ITEM | %d QUARTERLY_SETTLEMENT",
             len(line_items), len(settlements))

    # Attach source hashes for downstream manifest
    line_items.attrs["source_hashes"] = source_hashes

    log.info("Stage 2 complete.")
    return registry, engagements, line_items, settlements


# ---------------------------------------------------------------------------
# Stage 3 — Validation & Reconciliation
# ---------------------------------------------------------------------------

def stage3_validate(
    registry: pd.DataFrame,
    engagements: pd.DataFrame,
    line_items: pd.DataFrame,
    settlements: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:

    log.info("=" * 70)
    log.info("STAGE 3 — Validation & Reconciliation")
    log.info("=" * 70)

    source_hashes = line_items.attrs.get("source_hashes", {})

    known_engagement_ids = set(engagements["engagement_id"].str.upper())
    known_adviser_ids    = set(registry["adviser_id"])

    line_items = line_items.copy()
    line_items["_flags"] = ""

    quarantine_masks = []

    # -- Check 0: Malformed amounts (policy = quarantine, not zero) --
    malformed_amt_mask = line_items.get("_malformed_amount", pd.Series(False, index=line_items.index)).astype(bool)
    if malformed_amt_mask.any():
        line_items.loc[malformed_amt_mask, "_flags"] = line_items.loc[malformed_amt_mask, "_flags"].apply(
            lambda f: _build_flags(f.split("|") + ["MALFORMED_AMOUNT"])
        )
        quarantine_masks.append(malformed_amt_mask)

    # -- Check 1: Ghost engagements --
    ghost_eng_mask = (
        ~line_items["engagement_ref"].str.upper().isin(known_engagement_ids)
        & ~line_items["engagement_ref"].str.upper().str.startswith("QUARTERLY")
    )
    if ghost_eng_mask.any():
        bad_refs = line_items.loc[ghost_eng_mask, "engagement_ref"].unique().tolist()
        record_issue(Severity.WARNING, "ORPHAN_CLAIM_NO_ENGAGEMENT",
                     f"{ghost_eng_mask.sum()} claim(s) reference engagement IDs not in extract: {bad_refs}",
                     line_items.loc[ghost_eng_mask, "claim_id"].tolist())
        line_items.loc[ghost_eng_mask, "_flags"] = line_items.loc[ghost_eng_mask, "_flags"].apply(
            lambda f: _build_flags(f.split("|") + ["ORPHAN_CLAIM_NO_ENGAGEMENT"])
        )
        # Orphan claims: keep in clean (exclusion risks under-disclosure)

    # -- Check 2: Ghost advisers --
    ghost_adv_mask = (
        line_items["adviser_id_normalized"].notna()
        & ~line_items["adviser_id_normalized"].isin(known_adviser_ids)
    ) | line_items["adviser_id_normalized"].isna()

    if ghost_adv_mask.any():
        bad_advs = line_items.loc[ghost_adv_mask, "adviser_ref"].unique().tolist()
        record_issue(Severity.CRITICAL, "UNREGISTERED_ADVISER_REF",
                     f"{ghost_adv_mask.sum()} claim(s) reference advisers not in registry: {bad_advs}",
                     line_items.loc[ghost_adv_mask, "claim_id"].tolist())
        line_items.loc[ghost_adv_mask, "_flags"] = line_items.loc[ghost_adv_mask, "_flags"].apply(
            lambda f: _build_flags(f.split("|") + ["UNREGISTERED_ADVISER_REF"])
        )
        quarantine_masks.append(ghost_adv_mask)

    # -- Check 3: Claims on cancelled engagements --
    cancelled_eng_ids = set(
        engagements.loc[
            engagements["status"].isin(POLICY["cancelled_statuses"]),
            "engagement_id"
        ]
    )
    if cancelled_eng_ids:
        cancelled_mask = line_items["engagement_ref"].isin(cancelled_eng_ids)
        if cancelled_mask.any():
            record_issue(Severity.CRITICAL, "CLAIMS_ON_CANCELLED_ENGAGEMENT",
                         f"{cancelled_mask.sum()} claim(s) linked to cancelled engagements — quarantined",
                         line_items.loc[cancelled_mask, "claim_id"].tolist())
            line_items.loc[cancelled_mask, "_flags"] = line_items.loc[cancelled_mask, "_flags"].apply(
                lambda f: _build_flags(f.split("|") + ["CLAIMS_ON_CANCELLED_ENGAGEMENT"])
            )
            quarantine_masks.append(cancelled_mask)
    else:
        log.info("[validation] No cancelled engagements in extract")

    # -- Check 4: Late submissions --
    merged_dates = line_items.reset_index(drop=True).merge(
        engagements[["engagement_id", "engagement_date"]],
        left_on="engagement_ref", right_on="engagement_id", how="left",
    )
    claim_dates = pd.to_datetime(merged_dates["claim_date"])
    eng_dates   = pd.to_datetime(merged_dates["engagement_date"])
    days_late   = (claim_dates - eng_dates).dt.days
    days_late.index = line_items.index
    late_mask = days_late.fillna(0) > POLICY["late_submission_days"]

    if late_mask.any():
        record_issue(Severity.WARNING, "LATE_SUBMISSION",
                     f"{late_mask.sum()} claim(s) submitted > {POLICY['late_submission_days']} days after engagement",
                     line_items.loc[late_mask, "claim_id"].tolist())
        line_items.loc[late_mask, "_flags"] = line_items.loc[late_mask, "_flags"].apply(
            lambda f: _build_flags(f.split("|") + ["LATE_SUBMISSION"])
        )

    # Build combined quarantine mask
    if quarantine_masks:
        combined_quarantine = quarantine_masks[0]
        for m in quarantine_masks[1:]:
            combined_quarantine = combined_quarantine | m
    else:
        combined_quarantine = pd.Series(False, index=line_items.index)

    quarantine  = line_items[combined_quarantine].copy()
    clean_items = line_items[~combined_quarantine].copy()

    total_quarantine_gbp = quarantine["amount_gbp"].fillna(0).sum()
    log.warning(
        "[validation] Quarantined %d claim(s) totalling GBP %.2f — written to quarantine_claims.csv",
        len(quarantine), total_quarantine_gbp,
    )

    # -- Check 5: CRM vs Concur reconciliation per engagement --
    log.info("[reconciliation] Comparing crm_recorded_total_gbp vs Concur line items per engagement")

    concur_by_eng = (
        clean_items
        .groupby("engagement_ref")["amount_gbp"]
        .sum()
        .reset_index()
        .rename(columns={"amount_gbp": "concur_claims_total_gbp", "engagement_ref": "engagement_id"})
    )

    reconciliation = engagements[[
        "engagement_id", "engagement_date", "adviser_id", "adviser_name",
        "engagement_type", "agreed_fee_gbp", "crm_recorded_total_gbp", "status",
    ]].merge(concur_by_eng, on="engagement_id", how="left")

    reconciliation["concur_claims_total_gbp"] = reconciliation["concur_claims_total_gbp"].fillna(0)
    reconciliation["crm_concur_delta_gbp"] = (
        reconciliation["crm_recorded_total_gbp"] - reconciliation["concur_claims_total_gbp"]
    )
    threshold = float(POLICY["reconciliation_threshold_gbp"])
    reconciliation["mismatch_exceeds_threshold"] = (
        reconciliation["crm_concur_delta_gbp"].abs() > threshold
    )

    mismatch_count = reconciliation["mismatch_exceeds_threshold"].sum()
    if mismatch_count:
        record_issue(Severity.WARNING, "CLAIM_CRM_MISMATCH",
                     f"{mismatch_count} engagement(s) have CRM vs Concur delta > GBP {POLICY['reconciliation_threshold_gbp']}")

    log.info(
        "[reconciliation] Structural note: crm_recorded_total_gbp includes the advisory fee component. "
        "Concur captures expense reimbursements only. Delta ~ agreed_fee_gbp is architecturally expected "
        "and still flagged so compliance confirms each case."
    )

    # -- Quarterly settlement tagging --
    advisers_with_qs = set()
    if len(settlements):
        sett = settlements.copy()
        sett["adviser_id_normalized"] = sett["adviser_ref"].apply(
            lambda r: _normalize_adviser_id(r) or r
        )
        advisers_with_qs = set(
            sett.loc[sett["adviser_id_normalized"].isin(known_adviser_ids), "adviser_id_normalized"]
        )
        log.info("[validation] %d adviser(s) have QUARTERLY_SETTLEMENT records (excluded from totals)",
                 len(advisers_with_qs))

    mismatch_advisers = set(
        reconciliation.loc[reconciliation["mismatch_exceeds_threshold"], "adviser_id"]
    )

    reconciliation.attrs["mismatch_advisers"] = mismatch_advisers
    reconciliation.attrs["advisers_with_qs"]  = advisers_with_qs
    reconciliation.attrs["source_hashes"]     = source_hashes

    log.info("Stage 3 complete. Clean: %d | Quarantined: %d | Reconciliation rows: %d",
             len(clean_items), len(quarantine), len(reconciliation))
    return clean_items, quarantine, reconciliation


# ---------------------------------------------------------------------------
# Stage 4 — Aggregation
# ---------------------------------------------------------------------------

def stage4_aggregate(
    registry: pd.DataFrame,
    engagements: pd.DataFrame,
    clean_items: pd.DataFrame,
    reconciliation: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:

    log.info("=" * 70)
    log.info("STAGE 4 — Aggregation")
    log.info("=" * 70)

    mismatch_advisers = reconciliation.attrs.get("mismatch_advisers", set())
    advisers_with_qs  = reconciliation.attrs.get("advisers_with_qs", set())

    # Advisory fees from CRM
    advisory_fees = (
        engagements
        .groupby("adviser_id")["agreed_fee_gbp"]
        .sum()
        .reset_index()
        .rename(columns={"agreed_fee_gbp": "advisory_fees_gbp"})
    )

    # Concur claims by MiFID II category
    clean_items = clean_items.copy()
    clean_items["output_col"] = clean_items["claim_category"].str.upper().map(CLAIM_CATEGORY_MAP)

    unmapped = clean_items[clean_items["output_col"].isna()]["claim_category"].unique()
    if len(unmapped):
        log.warning("[aggregation] Unmapped claim categories (excluded): %s", unmapped)

    mapped = clean_items[clean_items["output_col"].notna()]

    claims_pivot = (
        mapped
        .groupby(["adviser_id_normalized", "output_col"])["amount_gbp"]
        .sum()
        .unstack(fill_value=0)
        .reset_index()
        .rename(columns={"adviser_id_normalized": "adviser_id"})
    )

    for col in ["hospitality_gbp", "travel_accommodation_gbp", "training_cpd_gbp"]:
        if col not in claims_pivot.columns:
            claims_pivot[col] = 0.0
            log.info("[aggregation] Category '%s' has no claims in this extract — output as 0.00", col)

    # Lineage: contributing IDs per adviser (persisted to CSV in Stage 5)
    lineage_claims = (
        mapped[["adviser_id_normalized", "claim_id", "output_col", "amount_gbp"]]
        .rename(columns={"adviser_id_normalized": "adviser_id", "output_col": "category"})
        .copy()
    )
    lineage_engagements = (
        engagements[["engagement_id", "adviser_id", "agreed_fee_gbp"]]
        .rename(columns={"agreed_fee_gbp": "fee_gbp"})
        .copy()
    )

    # Assemble adviser summary
    summary = (
        registry
        .merge(advisory_fees, on="adviser_id", how="left")
        .merge(claims_pivot,  on="adviser_id", how="left")
    )

    for col in ["advisory_fees_gbp", "hospitality_gbp", "travel_accommodation_gbp", "training_cpd_gbp"]:
        summary[col] = summary[col].fillna(0.0).round(2)

    summary["total_disclosed_inducement_gbp"] = (
        summary["advisory_fees_gbp"]
        + summary["hospitality_gbp"]
        + summary["travel_accommodation_gbp"]
        + summary["training_cpd_gbp"]
    ).round(2)

    # Data quality flags per adviser
    def build_flags(row):
        flags = []
        aid = row["adviser_id"]
        if aid in mismatch_advisers:
            flags.append("CLAIM_CRM_MISMATCH")
        if aid in advisers_with_qs:
            flags.append("QUARTERLY_SETTLEMENT_PRESENT")
        if clean_items[
            (clean_items["adviser_id_normalized"] == aid)
            & (clean_items["_flags"].str.contains("ORPHAN_CLAIM_NO_ENGAGEMENT", na=False))
        ].shape[0]:
            flags.append("ORPHAN_CLAIM_NO_ENGAGEMENT")
        if clean_items[
            (clean_items["adviser_id_normalized"] == aid)
            & (clean_items["_flags"].str.contains("LATE_SUBMISSION", na=False))
        ].shape[0]:
            flags.append("LATE_SUBMISSION")
        return _build_flags(flags)

    summary["data_quality_flags"] = summary.apply(build_flags, axis=1)

    # -- Monetary invariant assertions --
    component_sum = (
        summary["advisory_fees_gbp"]
        + summary["hospitality_gbp"]
        + summary["travel_accommodation_gbp"]
        + summary["training_cpd_gbp"]
    ).round(2)

    assert (summary["total_disclosed_inducement_gbp"] == component_sum).all(), \
        "INVARIANT VIOLATION: total_disclosed_inducement_gbp != sum of category columns"
    assert (summary["total_disclosed_inducement_gbp"] >= 0).all(), \
        "INVARIANT VIOLATION: negative total_disclosed_inducement_gbp detected"
    assert not summary["total_disclosed_inducement_gbp"].isna().any(), \
        "INVARIANT VIOLATION: NaN in total_disclosed_inducement_gbp"
    assert not summary.duplicated("adviser_id").any(), \
        "INVARIANT VIOLATION: duplicate adviser_id in output"
    assert len(summary) == len(registry), \
        "INVARIANT VIOLATION: output row count != registry row count"

    log.info("[aggregation] All monetary invariants satisfied")
    log.info("[aggregation] Category totals: advisory=%.2f | hospitality=%.2f | "
             "travel_accom=%.2f | training_cpd=%.2f | TOTAL=%.2f",
             summary["advisory_fees_gbp"].sum(),
             summary["hospitality_gbp"].sum(),
             summary["travel_accommodation_gbp"].sum(),
             summary["training_cpd_gbp"].sum(),
             summary["total_disclosed_inducement_gbp"].sum())

    log.info("Stage 4 complete.")
    return summary, lineage_claims, lineage_engagements


# ---------------------------------------------------------------------------
# Stage 5 — Output Generation (deterministic / idempotent)
# ---------------------------------------------------------------------------

def stage5_output(
    summary: pd.DataFrame,
    quarantine: pd.DataFrame,
    reconciliation: pd.DataFrame,
    lineage_claims: pd.DataFrame,
    lineage_engagements: pd.DataFrame,
) -> None:

    log.info("=" * 70)
    log.info("STAGE 5 — Output Generation")
    log.info("=" * 70)

    run_id    = str(uuid.uuid4())
    run_ts    = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    src_hash  = reconciliation.attrs.get("source_hashes", {})

    # -- Stable serialization helpers --
    def _fmt_money(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
        df = df.copy()
        for c in cols:
            if c in df.columns:
                df[c] = df[c].apply(lambda v: _two_dp(v) if pd.notna(v) else "")
        return df

    money_cols = [
        "advisory_fees_gbp", "hospitality_gbp", "travel_accommodation_gbp",
        "training_cpd_gbp", "total_disclosed_inducement_gbp",
    ]

    # Primary output — stable sort by adviser_id, stable numeric formatting
    output_cols = [
        "adviser_id", "full_name", "firm_name", "country",
        "advisory_fees_gbp", "hospitality_gbp", "travel_accommodation_gbp",
        "training_cpd_gbp", "total_disclosed_inducement_gbp",
        "inducement_disclosure_required", "data_quality_flags",
    ]
    summary_out = _stable_sort(summary[output_cols].copy(), by=["adviser_id"])
    summary_out = _fmt_money(summary_out, money_cols)
    summary_path = OUTPUT_DIR / "adviser_inducements_summary.csv"
    summary_out.to_csv(summary_path, index=False)
    log.info("[output] adviser_inducements_summary.csv — %d rows", len(summary_out))

    # Quarantine output
    q_path = OUTPUT_DIR / "quarantine_claims.csv"
    if len(quarantine):
        q_out = _stable_sort(
            quarantine.drop(columns=["_flags", "_malformed_amount", "amount_gbp_raw"], errors="ignore"),
            by=["claim_id"]
        )
        q_out.to_csv(q_path, index=False)
        log.info("[output] quarantine_claims.csv — %d rows, GBP %.2f unattributed",
                 len(q_out), quarantine["amount_gbp"].fillna(0).sum())
    else:
        log.info("[output] No quarantine claims")

    # Reconciliation report
    recon_out = _stable_sort(
        reconciliation.copy(),
        by=["engagement_id"]
    )
    recon_cols = [
        "engagement_id", "engagement_date", "adviser_id", "adviser_name",
        "engagement_type", "agreed_fee_gbp", "crm_recorded_total_gbp",
        "concur_claims_total_gbp", "crm_concur_delta_gbp", "mismatch_exceeds_threshold", "status",
    ]
    recon_out[[c for c in recon_cols if c in recon_out.columns]].to_csv(
        OUTPUT_DIR / "reconciliation_report.csv", index=False
    )
    log.info("[output] reconciliation_report.csv — %d rows", len(recon_out))

    # Lineage outputs — full audit traceability
    if len(lineage_claims):
        _stable_sort(lineage_claims, by=["adviser_id", "claim_id"]).to_csv(
            OUTPUT_DIR / "lineage_claims.csv", index=False
        )
        log.info("[output] lineage_claims.csv — %d rows", len(lineage_claims))

    if len(lineage_engagements):
        _stable_sort(lineage_engagements, by=["adviser_id", "engagement_id"]).to_csv(
            OUTPUT_DIR / "lineage_engagements.csv", index=False
        )
        log.info("[output] lineage_engagements.csv — %d rows", len(lineage_engagements))

    # Pipeline metrics — data drift observability
    total_clean   = len(summary)
    total_issues  = len([i for i in _issues if i["severity"] in ("CRITICAL", "BLOCKING")])
    metrics = {
        "run_id":                  run_id,
        "run_timestamp":           run_ts,
        "pipeline_version":        PIPELINE_VERSION,
        "adviser_count":           total_clean,
        "flagged_adviser_count":   int((summary_out["data_quality_flags"] != "").sum()),
        "quarantine_claim_count":  len(quarantine),
        "quarantine_rate_pct":     round(
            len(quarantine) / max(len(quarantine) + total_clean, 1) * 100, 2
        ),
        "total_disclosed_gbp":     float(summary["total_disclosed_inducement_gbp"].sum()),
        "issue_counts":            {s.value: 0 for s in Severity},
        "source_hashes":           src_hash,
    }
    for issue in _issues:
        metrics["issue_counts"][issue["severity"]] += 1

    (OUTPUT_DIR / "pipeline_metrics.json").write_text(
        json.dumps(metrics, indent=2), encoding="utf-8"
    )
    log.info("[output] pipeline_metrics.json written")

    # Run manifest — replay identity
    manifest_lines = [
        f"run_id:              {run_id}",
        f"pipeline_version:    {PIPELINE_VERSION}",
        f"run_timestamp:       {run_ts}",
        f"source_registry:     {SOURCE_FILES['registry']}",
        f"source_engagements:  {SOURCE_FILES['engagements']}",
        f"source_claims:       {SOURCE_FILES['claims']}",
        f"hash_registry:       {src_hash.get('registry', 'n/a')}",
        f"hash_engagements:    {src_hash.get('engagements', 'n/a')}",
        f"hash_claims:         {src_hash.get('claims', 'n/a')}",
        f"adviser_rows:        {len(summary_out)}",
        f"flagged_advisers:    {(summary_out['data_quality_flags'] != '').sum()}",
        f"quarantine_claims:   {len(quarantine)}",
        f"total_disclosed_gbp: {_two_dp(summary['total_disclosed_inducement_gbp'].sum())}",
        f"blocking_issues:     {metrics['issue_counts']['BLOCKING']}",
        f"critical_issues:     {metrics['issue_counts']['CRITICAL']}",
    ]
    (OUTPUT_DIR / "run_manifest.txt").write_text(
        "\n".join(manifest_lines) + "\n", encoding="utf-8"
    )
    log.info("[output] run_manifest.txt written (run_id: %s)", run_id)
    log.info("=" * 70)
    log.info("PIPELINE COMPLETE — outputs: %s", OUTPUT_DIR.resolve())
    log.info("=" * 70)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def run_pipeline():
    global _issues
    _issues = []

    log.info("Meridian Capital MiFID II Pipeline v%s — starting run", PIPELINE_VERSION)
    log.info("Run timestamp: %s", datetime.now(timezone.utc).isoformat())

    registry, engagements, claims                    = stage1_ingest()
    registry, engagements, line_items, settlements   = stage2_standardize(registry, engagements, claims)
    clean_items, quarantine, reconciliation          = stage3_validate(registry, engagements, line_items, settlements)
    summary, lineage_claims, lineage_engagements     = stage4_aggregate(registry, engagements, clean_items, reconciliation)
    stage5_output(summary, quarantine, reconciliation, lineage_claims, lineage_engagements)


if __name__ == "__main__":
    run_pipeline()
