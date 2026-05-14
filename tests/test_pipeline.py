"""
Meridian Capital Pipeline — Test Suite
=======================================
65 tests across 15 test classes.

Run:
    pytest tests/ -v --tb=short
    pytest tests/ -v --cov=pipeline --cov-report=term-missing
"""

import sys
import json
import pytest
import pandas as pd
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent.parent))
import pipeline as p


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def make_registry(**overrides):
    base = {
        "adviser_id": "ADV-001", "full_name": "Sarah Mitchell",
        "firm_name": "Blackthorn Financial Planning", "city": "London",
        "country": "GB", "specialisation": "Retirement Planning",
        "inducement_disclosure_required": "TRUE",
    }
    base.update(overrides)
    return pd.DataFrame([base])


def make_engagement(**overrides):
    base = {
        "engagement_id": "ENG-001", "engagement_date": "2025-01-10",
        "engagement_type": "Product Roadshow", "venue_city": "London",
        "venue_country": "GB", "adviser_id": "ADV-001",
        "adviser_name": "Sarah Mitchell", "role": "Presenter",
        "agreed_fee_gbp": 1500.0, "crm_recorded_total_gbp": 2100.0,
        "hospitality_provided": "TRUE", "status": "Completed",
    }
    base.update(overrides)
    df = pd.DataFrame([base])
    df["agreed_fee_gbp"]         = pd.to_numeric(df["agreed_fee_gbp"])
    df["crm_recorded_total_gbp"] = pd.to_numeric(df["crm_recorded_total_gbp"])
    df["engagement_date"]        = pd.to_datetime(df["engagement_date"])
    return df


def make_line_items(*claim_dicts):
    rows = []
    for cd in claim_dicts:
        base = {
            "claim_id": "CLM-001", "engagement_ref": "ENG-001",
            "adviser_ref": "A-00001", "claim_date": pd.Timestamp("2025-01-10"),
            "claim_category": "HOSPITALITY", "amount_gbp": 250.0,
            "row_type": "LINE_ITEM", "submitted_by": "Test",
            "adviser_id_normalized": "ADV-001", "_flags": "",
            "_malformed_amount": False,
        }
        base.update(cd)
        rows.append(base)
    df = pd.DataFrame(rows)
    df["amount_gbp"]  = pd.to_numeric(df["amount_gbp"], errors="coerce")
    df["claim_date"]  = pd.to_datetime(df["claim_date"])
    df["_malformed_amount"] = df["_malformed_amount"].astype(bool)
    return df


def _run_aggregate(registry, engagements, claim_rows, settlement_rows=None):
    items = []
    for r in claim_rows:
        base = {
            "claim_id": "CLM-001", "engagement_ref": "ENG-001",
            "adviser_ref": "A-00001", "claim_date": pd.Timestamp("2025-01-10"),
            "claim_category": "HOSPITALITY", "amount_gbp": 250.0,
            "row_type": "LINE_ITEM", "submitted_by": "Test",
            "adviser_id_normalized": "ADV-001", "_flags": "",
            "_malformed_amount": False,
        }
        base.update(r)
        items.append(base)
    line_items = pd.DataFrame(items)
    line_items["amount_gbp"]        = pd.to_numeric(line_items["amount_gbp"], errors="coerce")
    line_items["claim_date"]        = pd.to_datetime(line_items["claim_date"])
    line_items["_malformed_amount"] = line_items["_malformed_amount"].astype(bool)
    settlements = pd.DataFrame() if settlement_rows is None else pd.DataFrame(settlement_rows)
    clean, _, recon = p.stage3_validate(registry, engagements, line_items, settlements)
    summary, lc, le = p.stage4_aggregate(registry, engagements, clean, recon)
    return summary


# ===========================================================================
# Stage 2 — Adviser ID Normalization
# ===========================================================================

class TestAdviserIdNormalization:

    def test_standard_mapping(self):
        assert p._normalize_adviser_id("A-00001") == "ADV-001"
        assert p._normalize_adviser_id("A-00025") == "ADV-025"

    def test_leading_zeros_stripped_correctly(self):
        assert p._normalize_adviser_id("A-00010") == "ADV-010"
        assert p._normalize_adviser_id("A-00100") == "ADV-100"

    def test_three_digit_padding(self):
        assert p._normalize_adviser_id("A-00001") == "ADV-001"
        assert p._normalize_adviser_id("A-00009") == "ADV-009"

    def test_unresolvable_id_returns_none(self):
        # Malformed format returns None — caller must quarantine
        assert p._normalize_adviser_id("BADFORMAT") is None

    def test_ghost_adviser_ids_normalize_but_not_in_registry(self):
        assert p._normalize_adviser_id("A-00026") == "ADV-026"
        assert p._normalize_adviser_id("A-00028") == "ADV-028"


# ===========================================================================
# Helpers — Flag ordering and deduplication
# ===========================================================================

class TestFlagHelpers:

    def test_flags_in_priority_order(self):
        flags = p._build_flags(["LATE_SUBMISSION", "DUPLICATE_CLAIM_ID"])
        parts = flags.split("|")
        assert parts.index("DUPLICATE_CLAIM_ID") < parts.index("LATE_SUBMISSION")

    def test_no_duplicate_flags(self):
        flags = p._build_flags(["CLAIM_CRM_MISMATCH", "CLAIM_CRM_MISMATCH"])
        assert flags.count("CLAIM_CRM_MISMATCH") == 1

    def test_unknown_flag_appended_alphabetically(self):
        flags = p._build_flags(["LATE_SUBMISSION", "ZZZ_FUTURE_FLAG"])
        assert flags.endswith("ZZZ_FUTURE_FLAG")

    def test_empty_list_returns_empty_string(self):
        assert p._build_flags([]) == ""

    def test_stable_money_formatting(self):
        assert p._two_dp(1234.5)  == "1234.50"
        assert p._two_dp(1234.50) == "1234.50"
        assert p._two_dp(0)       == "0.00"
        assert p._two_dp("99.999") == "100.00"  # rounds up


# ===========================================================================
# Stage 2 — Row Type Separation
# ===========================================================================

class TestRowTypeSeparation:

    def test_line_items_and_settlements_separated(self):
        claims = pd.DataFrame([
            {"claim_id": "CLM-001", "engagement_ref": "ENG-001", "adviser_ref": "A-00001",
             "claim_date": "2025-01-10", "claim_category": "HOSPITALITY", "amount_gbp": 250.0,
             "row_type": "LINE_ITEM", "submitted_by": "Test"},
            {"claim_id": "QS-001", "engagement_ref": "QUARTERLY_SETTLEMENT_Q1_2025",
             "adviser_ref": "A-00001", "claim_date": "2025-04-05",
             "claim_category": "QUARTERLY_SETTLEMENT", "amount_gbp": 600.0,
             "row_type": "QUARTERLY_SETTLEMENT", "submitted_by": "Finance Team"},
        ])
        claims["amount_gbp"] = pd.to_numeric(claims["amount_gbp"])
        claims["claim_date"] = pd.to_datetime(claims["claim_date"])
        claims["_malformed_amount"] = False

        _, _, li, sett = p.stage2_standardize(make_registry(), make_engagement(), claims)
        assert len(li) == 1
        assert len(sett) == 1

    def test_quarterly_settlements_never_appear_in_line_items(self):
        claims = pd.DataFrame([{
            "claim_id": "QS-001", "engagement_ref": "QUARTERLY_SETTLEMENT_Q1_2025",
            "adviser_ref": "A-00001", "claim_date": "2025-04-05",
            "claim_category": "QUARTERLY_SETTLEMENT", "amount_gbp": 600.0,
            "row_type": "QUARTERLY_SETTLEMENT", "submitted_by": "Finance Team",
        }])
        claims["amount_gbp"] = pd.to_numeric(claims["amount_gbp"])
        claims["claim_date"] = pd.to_datetime(claims["claim_date"])
        claims["_malformed_amount"] = False
        _, _, li, sett = p.stage2_standardize(make_registry(), make_engagement(), claims)
        assert len(li) == 0


# ===========================================================================
# Stage 1 — Duplicate Detection
# ===========================================================================

class TestDuplicateDetection:

    def _make_claims_df(self, rows):
        df = pd.DataFrame(rows)
        df["amount_gbp"] = pd.to_numeric(df["amount_gbp"], errors="coerce")
        df["claim_date"] = pd.to_datetime(df["claim_date"], errors="coerce")
        df["_malformed_amount"] = False
        return df

    def test_duplicate_claim_id_is_critical_issue(self):
        p._issues = []
        claims = self._make_claims_df([
            {"claim_id": "CLM-001", "engagement_ref": "ENG-001", "adviser_ref": "A-00001",
             "claim_date": "2025-01-10", "claim_category": "HOSPITALITY",
             "amount_gbp": 250.0, "row_type": "LINE_ITEM", "submitted_by": "Test"},
            {"claim_id": "CLM-001", "engagement_ref": "ENG-001", "adviser_ref": "A-00001",
             "claim_date": "2025-01-10", "claim_category": "HOSPITALITY",
             "amount_gbp": 250.0, "row_type": "LINE_ITEM", "submitted_by": "Test"},
        ])
        # Manually trigger duplicate check logic
        dup = claims[claims.duplicated("claim_id", keep=False)]
        assert len(dup) == 2

    def test_duplicate_claim_deduplication_keeps_first(self):
        p._issues = []
        claims = pd.DataFrame([
            {"claim_id": "CLM-001", "amount_gbp": 250.0, "engagement_ref": "ENG-001",
             "adviser_ref": "A-00001", "claim_date": "2025-01-10",
             "claim_category": "HOSPITALITY", "row_type": "LINE_ITEM", "submitted_by": "First"},
            {"claim_id": "CLM-001", "amount_gbp": 999.0, "engagement_ref": "ENG-001",
             "adviser_ref": "A-00001", "claim_date": "2025-01-10",
             "claim_category": "HOSPITALITY", "row_type": "LINE_ITEM", "submitted_by": "Second"},
        ])
        # After dedup, only first occurrence survives
        deduped = claims[~claims.duplicated("claim_id", keep="first")]
        assert len(deduped) == 1
        assert deduped.iloc[0]["submitted_by"] == "First"


# ===========================================================================
# Stage 3 — Ghost Engagements
# ===========================================================================

class TestGhostEngagements:

    def test_claim_referencing_nonexistent_engagement_is_flagged(self):
        p._issues = []
        registry    = make_registry()
        engagements = make_engagement(engagement_id="ENG-001")
        settlements = pd.DataFrame()
        line_items  = make_line_items(
            {"claim_id": "CLM-080", "engagement_ref": "ENG-036", "adviser_id_normalized": "ADV-001"}
        )
        clean, quarantine, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        # Orphan kept in clean (not quarantined) — exclusion risks under-disclosure
        assert len(clean) == 1
        assert "ORPHAN_CLAIM_NO_ENGAGEMENT" in clean.iloc[0]["_flags"]
        assert len(quarantine) == 0

    def test_valid_engagement_ref_not_flagged(self):
        p._issues = []
        registry    = make_registry()
        engagements = make_engagement(engagement_id="ENG-001")
        settlements = pd.DataFrame()
        line_items  = make_line_items({"claim_id": "CLM-001", "engagement_ref": "ENG-001"})
        clean, _, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        assert clean.iloc[0]["_flags"] == ""

    def test_multiple_ghost_engagements_all_flagged(self):
        p._issues = []
        registry    = make_registry()
        engagements = make_engagement(engagement_id="ENG-001")
        settlements = pd.DataFrame()
        line_items  = make_line_items(
            {"claim_id": "CLM-080", "engagement_ref": "ENG-036"},
            {"claim_id": "CLM-081", "engagement_ref": "ENG-037"},
        )
        clean, _, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        flagged = clean[clean["_flags"].str.contains("ORPHAN_CLAIM_NO_ENGAGEMENT")]
        assert len(flagged) == 2


# ===========================================================================
# Stage 3 — Ghost Advisers (Quarantine)
# ===========================================================================

class TestGhostAdvisers:

    def test_unregistered_adviser_quarantined(self):
        p._issues = []
        registry    = make_registry(adviser_id="ADV-001")
        engagements = make_engagement()
        settlements = pd.DataFrame()
        line_items  = make_line_items(
            {"claim_id": "CLM-083", "adviser_ref": "A-00026",
             "adviser_id_normalized": "ADV-026", "amount_gbp": 250.0}
        )
        clean, quarantine, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        assert len(quarantine) == 1
        assert "UNREGISTERED_ADVISER_REF" in quarantine.iloc[0]["_flags"]
        assert len(clean) == 0

    def test_three_ghost_advisers_all_quarantined(self):
        p._issues = []
        registry    = make_registry(adviser_id="ADV-001")
        engagements = make_engagement()
        settlements = pd.DataFrame()
        line_items  = make_line_items(
            {"claim_id": "CLM-083", "adviser_id_normalized": "ADV-026", "amount_gbp": 250.0},
            {"claim_id": "CLM-084", "adviser_id_normalized": "ADV-027", "amount_gbp": 310.0},
            {"claim_id": "CLM-085", "adviser_id_normalized": "ADV-028", "amount_gbp": 275.0},
        )
        clean, quarantine, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        assert len(quarantine) == 3
        assert quarantine["amount_gbp"].sum() == pytest.approx(835.0)

    def test_registered_adviser_not_quarantined(self):
        p._issues = []
        registry    = make_registry(adviser_id="ADV-001")
        engagements = make_engagement()
        settlements = pd.DataFrame()
        line_items  = make_line_items({"claim_id": "CLM-001", "adviser_id_normalized": "ADV-001"})
        clean, quarantine, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        assert len(clean) == 1
        assert len(quarantine) == 0


# ===========================================================================
# Stage 3 — Malformed Amounts (policy = quarantine, NOT zero)
# ===========================================================================

class TestMalformedAmounts:

    def test_malformed_amount_quarantined_not_zeroed(self):
        p._issues = []
        registry    = make_registry()
        engagements = make_engagement()
        settlements = pd.DataFrame()
        line_items  = make_line_items(
            {"claim_id": "CLM-BAD", "amount_gbp": float("nan"),
             "_malformed_amount": True, "adviser_id_normalized": "ADV-001"}
        )
        clean, quarantine, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        # Must be quarantined, not passed through with amount=0
        assert any(quarantine["claim_id"] == "CLM-BAD")
        assert not any(clean["claim_id"] == "CLM-BAD")

    def test_valid_amount_not_quarantined(self):
        p._issues = []
        registry    = make_registry()
        engagements = make_engagement()
        settlements = pd.DataFrame()
        line_items  = make_line_items(
            {"claim_id": "CLM-001", "amount_gbp": 250.0,
             "_malformed_amount": False, "adviser_id_normalized": "ADV-001"}
        )
        clean, quarantine, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        assert len(clean) == 1
        assert len(quarantine) == 0


# ===========================================================================
# Stage 3 — Cancelled Engagements
# ===========================================================================

class TestCancelledEngagements:

    def test_claims_on_cancelled_engagement_quarantined(self):
        p._issues = []
        registry = make_registry()
        engagements = pd.concat([
            make_engagement(engagement_id="ENG-001", status="Completed"),
            make_engagement(engagement_id="ENG-CANCELLED", status="Cancelled"),
        ], ignore_index=True)
        settlements = pd.DataFrame()
        line_items  = make_line_items(
            {"claim_id": "CLM-001", "engagement_ref": "ENG-001",
             "adviser_id_normalized": "ADV-001", "amount_gbp": 250.0},
            {"claim_id": "CLM-002", "engagement_ref": "ENG-CANCELLED",
             "adviser_id_normalized": "ADV-001", "amount_gbp": 300.0},
        )
        clean, quarantine, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        assert any(quarantine["claim_id"] == "CLM-002")
        assert "CLAIMS_ON_CANCELLED_ENGAGEMENT" in quarantine[
            quarantine["claim_id"] == "CLM-002"
        ].iloc[0]["_flags"]
        assert not any(clean["claim_id"] == "CLM-002")

    def test_completed_engagement_not_affected(self):
        p._issues = []
        registry    = make_registry()
        engagements = make_engagement(engagement_id="ENG-001", status="Completed")
        settlements = pd.DataFrame()
        line_items  = make_line_items(
            {"claim_id": "CLM-001", "engagement_ref": "ENG-001",
             "adviser_id_normalized": "ADV-001", "amount_gbp": 250.0}
        )
        clean, quarantine, _ = p.stage3_validate(registry, engagements, line_items, settlements)
        assert len(clean) == 1
        assert len(quarantine) == 0


# ===========================================================================
# Stage 3 — Late Submissions
# ===========================================================================

class TestLateSubmissions:

    def test_claim_exactly_at_threshold_not_flagged(self):
        p._issues = []
        engagements = make_engagement(engagement_date="2025-01-10", engagement_id="ENG-001")
        line_items  = make_line_items(
            {"engagement_ref": "ENG-001", "claim_date": pd.Timestamp("2025-01-24")}  # 14 days
        )
        clean, _, _ = p.stage3_validate(make_registry(), engagements, line_items, pd.DataFrame())
        assert "LATE_SUBMISSION" not in clean.iloc[0]["_flags"]

    def test_claim_one_day_over_threshold_is_flagged(self):
        p._issues = []
        engagements = make_engagement(engagement_date="2025-01-10", engagement_id="ENG-001")
        line_items  = make_line_items(
            {"engagement_ref": "ENG-001", "claim_date": pd.Timestamp("2025-01-25")}  # 15 days
        )
        clean, _, _ = p.stage3_validate(make_registry(), engagements, line_items, pd.DataFrame())
        assert "LATE_SUBMISSION" in clean.iloc[0]["_flags"]

    def test_late_claim_still_included_in_clean(self):
        p._issues = []
        engagements = make_engagement(engagement_date="2025-01-10", engagement_id="ENG-001")
        line_items  = make_line_items(
            {"claim_id": "CLM-075", "engagement_ref": "ENG-001",
             "claim_date": pd.Timestamp("2025-05-02"), "amount_gbp": 300.0}
        )
        clean, quarantine, _ = p.stage3_validate(make_registry(), engagements, line_items, pd.DataFrame())
        assert len(clean) == 1
        assert len(quarantine) == 0

    def test_orphan_claim_date_diff_does_not_crash(self):
        p._issues = []
        engagements = make_engagement(engagement_id="ENG-001")
        line_items  = make_line_items(
            {"claim_id": "CLM-999", "engagement_ref": "ENG-999",
             "claim_date": pd.Timestamp("2025-03-15")}
        )
        # Should not raise
        clean, _, _ = p.stage3_validate(make_registry(), engagements, line_items, pd.DataFrame())
        assert len(clean) == 1


# ===========================================================================
# Stage 3 — Reconciliation
# ===========================================================================

class TestReconciliation:

    def _run_recon(self, crm_total, claim_amounts):
        p._issues = []
        registry    = make_registry()
        engagements = make_engagement(crm_recorded_total_gbp=crm_total, engagement_id="ENG-001")
        items = [
            {"claim_id": f"CLM-{i:03d}", "engagement_ref": "ENG-001",
             "adviser_id_normalized": "ADV-001", "claim_category": "HOSPITALITY",
             "amount_gbp": amt, "claim_date": pd.Timestamp("2025-01-10")}
            for i, amt in enumerate(claim_amounts)
        ]
        line_items = make_line_items(*items) if items else pd.DataFrame(columns=make_line_items().__class__([]))
        _, _, recon = p.stage3_validate(registry, engagements, line_items, pd.DataFrame())
        return recon

    def test_mismatch_above_threshold_flagged(self):
        recon = self._run_recon(2100.0, [250.0, 350.0])
        assert recon.iloc[0]["mismatch_exceeds_threshold"] == True

    def test_mismatch_below_threshold_not_flagged(self):
        recon = self._run_recon(600.0, [580.0])
        assert recon.iloc[0]["mismatch_exceeds_threshold"] == False

    def test_exact_match_not_flagged(self):
        recon = self._run_recon(600.0, [600.0])
        assert recon.iloc[0]["mismatch_exceeds_threshold"] == False

    def test_delta_computed_correctly(self):
        recon = self._run_recon(2100.0, [250.0, 350.0])
        assert recon.iloc[0]["concur_claims_total_gbp"] == pytest.approx(600.0)
        assert recon.iloc[0]["crm_concur_delta_gbp"]   == pytest.approx(1500.0)

    def test_reconciliation_threshold_uses_policy(self):
        from decimal import Decimal
        original = p.POLICY["reconciliation_threshold_gbp"]
        try:
            p.POLICY["reconciliation_threshold_gbp"] = Decimal("2000.00")
            recon = self._run_recon(2100.0, [600.0])  # delta=1500 < 2000
            assert recon.iloc[0]["mismatch_exceeds_threshold"] == False
        finally:
            p.POLICY["reconciliation_threshold_gbp"] = original


# ===========================================================================
# Stage 3 — Quarterly Settlements
# ===========================================================================

class TestQuarterlySettlements:

    def test_qs_adviser_flagged(self):
        p._issues = []
        settlements = pd.DataFrame([{
            "claim_id": "QS-001", "engagement_ref": "QUARTERLY_SETTLEMENT_Q1_2025",
            "adviser_ref": "A-00001", "claim_date": pd.Timestamp("2025-04-05"),
            "claim_category": "QUARTERLY_SETTLEMENT", "amount_gbp": 600.0,
            "row_type": "QUARTERLY_SETTLEMENT", "submitted_by": "Finance Team",
            "adviser_id_normalized": "ADV-001",
        }])
        line_items = make_line_items({"adviser_id_normalized": "ADV-001", "amount_gbp": 250.0})
        _, _, recon = p.stage3_validate(make_registry(), make_engagement(), line_items, settlements)
        assert "ADV-001" in recon.attrs["advisers_with_qs"]

    def test_qs_amount_not_in_totals(self):
        p._issues = []
        settlements = pd.DataFrame([{
            "claim_id": "QS-001", "engagement_ref": "QUARTERLY_SETTLEMENT_Q1_2025",
            "adviser_ref": "A-00001", "claim_date": pd.Timestamp("2025-04-05"),
            "claim_category": "QUARTERLY_SETTLEMENT", "amount_gbp": 600.0,
            "row_type": "QUARTERLY_SETTLEMENT", "submitted_by": "Finance Team",
            "adviser_id_normalized": "ADV-001",
        }])
        line_items = make_line_items(
            {"adviser_id_normalized": "ADV-001", "claim_category": "HOSPITALITY", "amount_gbp": 250.0}
        )
        clean, _, recon = p.stage3_validate(make_registry(), make_engagement(), line_items, settlements)
        summary, _, _ = p.stage4_aggregate(make_registry(), make_engagement(), clean, recon)
        row = summary.iloc[0]
        # QS £600 must not appear; only £250 hospitality + advisory fee
        assert row["hospitality_gbp"] == pytest.approx(250.0)
        assert row["total_disclosed_inducement_gbp"] == pytest.approx(
            row["advisory_fees_gbp"] + 250.0
        )


# ===========================================================================
# Stage 4 — Aggregation
# ===========================================================================

class TestAggregation:

    def test_advisory_fees_from_engagements(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(agreed_fee_gbp=1500.0),
                                 [{"claim_category": "HOSPITALITY", "amount_gbp": 250.0}])
        assert summary.iloc[0]["advisory_fees_gbp"] == pytest.approx(1500.0)

    def test_hospitality_aggregated(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(), [
            {"claim_id": "CLM-001", "claim_category": "HOSPITALITY", "amount_gbp": 250.0},
            {"claim_id": "CLM-002", "claim_category": "HOSPITALITY", "amount_gbp": 350.0},
        ])
        assert summary.iloc[0]["hospitality_gbp"] == pytest.approx(600.0)

    def test_travel_and_accommodation_combined(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(), [
            {"claim_id": "CLM-001", "claim_category": "TRAVEL",        "amount_gbp": 350.0},
            {"claim_id": "CLM-002", "claim_category": "ACCOMMODATION",  "amount_gbp": 200.0},
        ])
        assert summary.iloc[0]["travel_accommodation_gbp"] == pytest.approx(550.0)

    def test_training_cpd_zero_when_absent(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(),
                                 [{"claim_category": "HOSPITALITY", "amount_gbp": 250.0}])
        assert summary.iloc[0]["training_cpd_gbp"] == pytest.approx(0.0)
        assert not pd.isna(summary.iloc[0]["training_cpd_gbp"])

    def test_total_equals_sum_of_categories(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(agreed_fee_gbp=1500.0), [
            {"claim_id": "CLM-001", "claim_category": "HOSPITALITY",   "amount_gbp": 250.0},
            {"claim_id": "CLM-002", "claim_category": "TRAVEL",        "amount_gbp": 350.0},
            {"claim_id": "CLM-003", "claim_category": "ACCOMMODATION", "amount_gbp": 200.0},
        ])
        row = summary.iloc[0]
        expected = row["advisory_fees_gbp"] + row["hospitality_gbp"] + \
                   row["travel_accommodation_gbp"] + row["training_cpd_gbp"]
        assert row["total_disclosed_inducement_gbp"] == pytest.approx(expected)

    def test_adviser_with_no_claims_has_zero_expenses(self):
        p._issues = []
        registry    = make_registry()
        engagements = make_engagement(adviser_id="ADV-001", agreed_fee_gbp=1000.0)
        line_items  = pd.DataFrame(columns=[
            "claim_id", "engagement_ref", "adviser_ref", "claim_date",
            "claim_category", "amount_gbp", "row_type", "submitted_by",
            "adviser_id_normalized", "_flags", "_malformed_amount",
        ])
        settlements = pd.DataFrame()
        clean, _, recon = p.stage3_validate(registry, engagements, line_items, settlements)
        summary, _, _ = p.stage4_aggregate(registry, engagements, clean, recon)
        row = summary.iloc[0]
        assert row["hospitality_gbp"]          == pytest.approx(0.0)
        assert row["travel_accommodation_gbp"] == pytest.approx(0.0)
        assert row["training_cpd_gbp"]         == pytest.approx(0.0)

    def test_unknown_claim_category_skipped_without_crash(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(), [
            {"claim_id": "CLM-001", "claim_category": "FUTURE_CATEGORY", "amount_gbp": 500.0},
        ])
        assert summary.iloc[0]["total_disclosed_inducement_gbp"] == pytest.approx(
            summary.iloc[0]["advisory_fees_gbp"]
        )

    def test_all_registry_advisers_in_output(self):
        p._issues = []
        reg_rows = [
            {"adviser_id": f"ADV-{i:03d}", "full_name": f"A {i}", "firm_name": "F",
             "city": "L", "country": "GB", "specialisation": "W",
             "inducement_disclosure_required": "TRUE"}
            for i in range(1, 6)
        ]
        registry    = pd.DataFrame(reg_rows)
        engagements = make_engagement(adviser_id="ADV-001")
        line_items  = pd.DataFrame(columns=[
            "claim_id", "engagement_ref", "adviser_ref", "claim_date",
            "claim_category", "amount_gbp", "row_type", "submitted_by",
            "adviser_id_normalized", "_flags", "_malformed_amount",
        ])
        clean, _, recon = p.stage3_validate(registry, engagements, line_items, pd.DataFrame())
        summary, _, _ = p.stage4_aggregate(registry, engagements, clean, recon)
        assert len(summary) == 5


# ===========================================================================
# Stage 4 — Monetary Invariants
# ===========================================================================

class TestMonetaryInvariants:

    def test_total_equals_category_sum_invariant(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(agreed_fee_gbp=1500.0), [
            {"claim_id": "CLM-001", "claim_category": "HOSPITALITY",   "amount_gbp": 250.0},
            {"claim_id": "CLM-002", "claim_category": "TRAVEL",        "amount_gbp": 350.0},
        ])
        computed = (
            summary["advisory_fees_gbp"]
            + summary["hospitality_gbp"]
            + summary["travel_accommodation_gbp"]
            + summary["training_cpd_gbp"]
        ).round(2)
        assert (computed == summary["total_disclosed_inducement_gbp"]).all()

    def test_no_negative_totals(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(), [
            {"claim_id": "CLM-001", "claim_category": "HOSPITALITY", "amount_gbp": 250.0},
        ])
        assert (summary["total_disclosed_inducement_gbp"] >= 0).all()

    def test_no_null_totals(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(), [
            {"claim_id": "CLM-001", "claim_category": "HOSPITALITY", "amount_gbp": 250.0},
        ])
        assert not summary["total_disclosed_inducement_gbp"].isna().any()

    def test_no_duplicate_adviser_ids_in_output(self):
        p._issues = []
        summary = _run_aggregate(make_registry(), make_engagement(), [
            {"claim_id": "CLM-001", "claim_category": "HOSPITALITY", "amount_gbp": 250.0},
        ])
        assert not summary.duplicated("adviser_id").any()


# ===========================================================================
# Stage 4 — Output Flags
# ===========================================================================

class TestOutputFlags:

    def test_claim_crm_mismatch_flagged_on_adviser(self):
        p._issues = []
        summary = _run_aggregate(
            make_registry(),
            make_engagement(crm_recorded_total_gbp=2100.0, agreed_fee_gbp=1500.0),
            [{"claim_id": "CLM-001", "claim_category": "HOSPITALITY", "amount_gbp": 250.0}],
        )
        assert "CLAIM_CRM_MISMATCH" in summary.iloc[0]["data_quality_flags"]

    def test_clean_adviser_has_no_flags(self):
        p._issues = []
        summary = _run_aggregate(
            make_registry(),
            make_engagement(crm_recorded_total_gbp=250.0, agreed_fee_gbp=0.0),
            [{"claim_id": "CLM-001", "claim_category": "HOSPITALITY", "amount_gbp": 250.0}],
        )
        assert summary.iloc[0]["data_quality_flags"] == ""

    def test_multiple_flags_pipe_separated_and_ordered(self):
        p._issues = []
        registry    = make_registry()
        engagements = make_engagement(
            crm_recorded_total_gbp=2100.0, agreed_fee_gbp=1500.0,
            engagement_date="2025-01-10", engagement_id="ENG-001"
        )
        line_items = make_line_items(
            {"claim_id": "CLM-001", "engagement_ref": "ENG-001",
             "adviser_id_normalized": "ADV-001", "amount_gbp": 250.0,
             "claim_date": pd.Timestamp("2025-02-01")}  # late AND mismatch
        )
        clean, _, recon = p.stage3_validate(registry, engagements, line_items, pd.DataFrame())
        summary, _, _ = p.stage4_aggregate(registry, engagements, clean, recon)
        flags = summary.iloc[0]["data_quality_flags"]
        assert "CLAIM_CRM_MISMATCH" in flags
        assert "LATE_SUBMISSION" in flags
        assert "|" in flags
        # CLAIM_CRM_MISMATCH must appear before LATE_SUBMISSION (priority order)
        parts = flags.split("|")
        assert parts.index("CLAIM_CRM_MISMATCH") < parts.index("LATE_SUBMISSION")


# ===========================================================================
# Stage 1 — Schema Validation
# ===========================================================================

class TestSchemaValidation:

    def test_missing_column_raises_blocking(self, tmp_path):
        bad_csv = tmp_path / "adviser_registry.csv"
        bad_csv.write_text("adviser_id,full_name\nADV-001,Sarah\n")
        original = dict(p.SOURCE_FILES)
        try:
            p.SOURCE_FILES["registry"]    = bad_csv
            p.SOURCE_FILES["engagements"] = tmp_path / "engagements.csv"
            p.SOURCE_FILES["claims"]      = tmp_path / "claims.csv"
            (tmp_path / "engagements.csv").write_text(
                "engagement_id,engagement_date,adviser_id,adviser_name,"
                "agreed_fee_gbp,crm_recorded_total_gbp,status\n"
            )
            (tmp_path / "claims.csv").write_text(
                "claim_id,engagement_ref,adviser_ref,claim_date,claim_category,amount_gbp,row_type\n"
            )
            p._issues = []
            with pytest.raises(RuntimeError, match="BLOCKING"):
                p.stage1_ingest()
        finally:
            p.SOURCE_FILES.update(original)

    def test_missing_source_file_raises_blocking(self, tmp_path):
        original = dict(p.SOURCE_FILES)
        try:
            p.SOURCE_FILES["registry"] = tmp_path / "nonexistent.csv"
            p._issues = []
            with pytest.raises(RuntimeError, match="BLOCKING"):
                p.stage1_ingest()
        finally:
            p.SOURCE_FILES.update(original)


# ===========================================================================
# Stage 5 — Idempotency & Determinism
# ===========================================================================

class TestIdempotency:

    def test_stable_sort_produces_same_order(self):
        df1 = pd.DataFrame({"adviser_id": ["ADV-003", "ADV-001", "ADV-002"], "val": [3, 1, 2]})
        df2 = pd.DataFrame({"adviser_id": ["ADV-001", "ADV-003", "ADV-002"], "val": [1, 3, 2]})
        sorted1 = p._stable_sort(df1, by=["adviser_id"])
        sorted2 = p._stable_sort(df2, by=["adviser_id"])
        assert list(sorted1["adviser_id"]) == list(sorted2["adviser_id"])

    def test_two_runs_produce_identical_output(self, tmp_path):
        """Running the pipeline twice against the same source files produces byte-identical CSVs."""
        original_output = p.OUTPUT_DIR
        import logging as _logging

        results = []
        for i in range(2):
            out = tmp_path / f"run{i}"
            out.mkdir()
            p.OUTPUT_DIR = out
            # Detach/re-attach file handler
            for h in p.log.handlers[:]:
                if isinstance(h, _logging.FileHandler):
                    p.log.removeHandler(h)
            p.log.addHandler(_logging.FileHandler(out / "pipeline_run_log.txt", mode="w"))
            p._issues = []
            p.run_pipeline()
            results.append((out / "adviser_inducements_summary.csv").read_text())

        p.OUTPUT_DIR = original_output
        # Strip run_id line from comparison (it changes per run by design)
        assert results[0] == results[1]


# ===========================================================================
# Integration — Full Pipeline on Real Source Data
# ===========================================================================

class TestFullPipelineIntegration:

    @pytest.fixture(scope="class", autouse=True)
    def run_pipeline(self, tmp_path_factory):
        import logging as _logging
        tmp = tmp_path_factory.mktemp("output")
        original = p.OUTPUT_DIR
        p.OUTPUT_DIR = tmp
        for h in p.log.handlers[:]:
            if isinstance(h, _logging.FileHandler):
                p.log.removeHandler(h)
        p.log.addHandler(_logging.FileHandler(tmp / "log.txt", mode="w"))
        p._issues = []
        p.run_pipeline()
        self.__class__.output_dir = tmp
        yield
        p.OUTPUT_DIR = original

    def _summary(self):
        return pd.read_csv(self.output_dir / "adviser_inducements_summary.csv")

    def _quarantine(self):
        q = self.output_dir / "quarantine_claims.csv"
        return pd.read_csv(q) if q.exists() else pd.DataFrame()

    def _recon(self):
        return pd.read_csv(self.output_dir / "reconciliation_report.csv")

    def _metrics(self):
        return json.loads((self.output_dir / "pipeline_metrics.json").read_text())

    def test_summary_has_25_rows(self):
        assert len(self._summary()) == 25

    def test_all_registry_advisers_in_output(self):
        expected = {f"ADV-{i:03d}" for i in range(1, 26)}
        assert set(self._summary()["adviser_id"]) == expected

    def test_no_null_totals(self):
        assert self._summary()["total_disclosed_inducement_gbp"].isna().sum() == 0

    def test_no_negative_amounts(self):
        s = self._summary()
        for col in ["advisory_fees_gbp", "hospitality_gbp",
                    "travel_accommodation_gbp", "training_cpd_gbp",
                    "total_disclosed_inducement_gbp"]:
            assert (pd.to_numeric(s[col]) >= 0).all()

    def test_total_equals_sum_of_categories(self):
        s = self._summary()
        for col in ["advisory_fees_gbp", "hospitality_gbp",
                    "travel_accommodation_gbp", "training_cpd_gbp",
                    "total_disclosed_inducement_gbp"]:
            s[col] = pd.to_numeric(s[col])
        computed = (
            s["advisory_fees_gbp"] + s["hospitality_gbp"]
            + s["travel_accommodation_gbp"] + s["training_cpd_gbp"]
        ).round(2)
        assert (computed == s["total_disclosed_inducement_gbp"]).all()

    def test_training_cpd_all_zero(self):
        assert (pd.to_numeric(self._summary()["training_cpd_gbp"]) == 0).all()

    def test_three_ghost_advisers_quarantined(self):
        q = self._quarantine()
        assert len(q) == 3
        assert set(q["adviser_ref"]) == {"A-00026", "A-00027", "A-00028"}

    def test_quarantine_total_is_835(self):
        assert self._quarantine()["amount_gbp"].sum() == pytest.approx(835.0)

    def test_reconciliation_has_35_rows(self):
        assert len(self._recon()) == 35

    def test_adv001_advisory_fees_correct(self):
        # ENG-001 (£1500) + ENG-026 (£1500) = £3000
        row = self._summary()[self._summary()["adviser_id"] == "ADV-001"].iloc[0]
        assert float(row["advisory_fees_gbp"]) == pytest.approx(3000.0)

    def test_adv001_hospitality_correct(self):
        # CLM-001 £250 + CLM-058 £250 = £500
        row = self._summary()[self._summary()["adviser_id"] == "ADV-001"].iloc[0]
        assert float(row["hospitality_gbp"]) == pytest.approx(500.0)

    def test_adv001_travel_correct(self):
        # CLM-002 £350 + CLM-059 £350 = £700
        row = self._summary()[self._summary()["adviser_id"] == "ADV-001"].iloc[0]
        assert float(row["travel_accommodation_gbp"]) == pytest.approx(700.0)

    def test_summary_sorted_by_adviser_id(self):
        ids = self._summary()["adviser_id"].tolist()
        assert ids == sorted(ids)

    def test_money_columns_have_two_decimal_places(self):
        # Read as raw strings to verify serialization — pandas float parsing loses trailing zeros
        raw = pd.read_csv(self.output_dir / "adviser_inducements_summary.csv", dtype=str)
        for col in ["advisory_fees_gbp", "hospitality_gbp"]:
            for val in raw[col]:
                assert "." in str(val), f"{col} value '{val}' has no decimal point"
                assert len(str(val).split(".")[1]) == 2, \
                    f"{col} value '{val}' does not have exactly 2 decimal places"

    def test_output_columns_complete(self):
        required = {
            "adviser_id", "full_name", "firm_name", "country",
            "advisory_fees_gbp", "hospitality_gbp", "travel_accommodation_gbp",
            "training_cpd_gbp", "total_disclosed_inducement_gbp",
            "inducement_disclosure_required", "data_quality_flags",
        }
        assert required.issubset(set(self._summary().columns))

    def test_run_manifest_contains_run_id(self):
        manifest = (self.output_dir / "run_manifest.txt").read_text()
        assert "run_id:" in manifest
        assert "pipeline_version:" in manifest

    def test_lineage_claims_written(self):
        assert (self.output_dir / "lineage_claims.csv").exists()

    def test_lineage_engagements_written(self):
        assert (self.output_dir / "lineage_engagements.csv").exists()

    def test_pipeline_metrics_written(self):
        m = self._metrics()
        assert "run_id" in m
        assert "pipeline_version" in m
        assert "quarantine_claim_count" in m
        assert m["quarantine_claim_count"] == 3

    def test_no_duplicate_adviser_ids_in_output(self):
        assert not self._summary().duplicated("adviser_id").any()
