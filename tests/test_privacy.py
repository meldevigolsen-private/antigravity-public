"""Tests for Top-N banking PII guardrails and k-anonymity suppression."""

from __future__ import annotations

import pytest

from netezza_dq.config import ColumnRuleOverride, TopNConfig
from netezza_dq.privacy import (
    SUPPRESSED_VALUE,
    apply_k_anonymity,
    compile_pii_patterns,
    evaluate_top_n_eligibility,
    is_pii_column_name,
)


@pytest.mark.parametrize(
    "col_name",
    [
        "CPR_NR",
        "cpr",
        "CUSTOMER_NAME",
        "FORNAVN",
        "ATEQ",
        "EMAIL_ADDR",
        "TELEFON",
        "TLF_NR",
        "ADRESSE",
        "KONTO",
        "KONTO_NR",
        "ACCOUNT_ID",
        "ACCOUNT_NR",
        "ACCOUNT_NO",
        "IBAN",
        "REG_NR",
        "CARD_PAN",
        "KUNDE_ID",
        "LOEN_AMT",
    ],
)
def test_pii_denylist_catches_en_da_gl_terms(col_name: str) -> None:
    assert is_pii_column_name(col_name) is True


@pytest.mark.parametrize(
    "col_name",
    [
        "ACCOUNT_STATUS",
        "COUNTRY_CODE",
        "CURRENCY_CODE",
        "COMPANY_SECTOR",  # contains "pan" inside "company" -> must NOT false-positive
        "IS_ACTIVE",
    ],
)
def test_pii_denylist_avoids_obvious_false_positives(col_name: str) -> None:
    assert is_pii_column_name(col_name) is False


def test_top_n_eligibility_rules_and_overrides() -> None:
    cfg = TopNConfig(enabled=True, max_distinct=25, min_count_k_anonymity=10)
    patterns = compile_pii_patterns()

    # PII column blocked by default
    ok, reason = evaluate_top_n_eligibility(
        column_name="CPR_NR",
        distinct_count=5,
        type_category="string",
        top_n_config=cfg,
        compiled_pii_patterns=patterns,
    )
    assert (ok, reason) == (False, "pii_pattern")

    # High cardinality blocked
    ok, reason = evaluate_top_n_eligibility(
        column_name="TX_CODE",
        distinct_count=100,
        type_category="string",
        top_n_config=cfg,
        compiled_pii_patterns=patterns,
    )
    assert (ok, reason) == (False, "high_cardinality")

    # YAML disable overrides low-cardinality safe column
    ok, reason = evaluate_top_n_eligibility(
        column_name="COUNTRY_CODE",
        distinct_count=2,
        type_category="string",
        top_n_config=cfg,
        column_override=ColumnRuleOverride(include_top_n=False),
        compiled_pii_patterns=patterns,
    )
    assert (ok, reason) == (False, "yaml_disabled")

    # YAML explicit enable overrides regex & cardinality
    ok, reason = evaluate_top_n_eligibility(
        column_name="ACCOUNT_STATUS",
        distinct_count=30,
        type_category="string",
        top_n_config=cfg,
        column_override=ColumnRuleOverride(include_top_n=True),
        compiled_pii_patterns=patterns,
    )
    assert (ok, reason) == (True, None)


def test_k_anonymity_collapses_rare_buckets() -> None:
    buckets = apply_k_anonymity(
        [("ACTIVE", 15), ("CLOSED", 12), ("FROZEN", 3), ("PENDING", 2)],
        non_null_total=32,
        top_k=10,
        min_count_k_anonymity=10,
    )
    assert len(buckets) == 3
    assert buckets[0]["value_text"] == "ACTIVE"
    assert buckets[0]["is_suppressed"] is False
    assert buckets[1]["value_text"] == "CLOSED"
    assert buckets[1]["is_suppressed"] is False
    assert buckets[2]["value_text"] == SUPPRESSED_VALUE
    assert buckets[2]["value_count"] == 5
    assert buckets[2]["is_suppressed"] is True
    assert sum(float(b["value_pct"]) for b in buckets) == pytest.approx(100.0, abs=0.01)
