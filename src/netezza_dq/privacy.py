"""Privacy guardrails for automatic Top-N profiling in a banking context."""

from __future__ import annotations

import re
from collections.abc import Sequence

from netezza_dq.config import ColumnRuleOverride, TopNConfig

SUPPRESSED_VALUE = "<suppressed>"

# Case-insensitive patterns covering English, Danish, and Greenlandic banking PII terms.
# Uses non-alphanumeric boundaries to reduce false positives (e.g. "company" won't match "pan").
DEFAULT_PII_PATTERNS: tuple[str, ...] = (
    # National / tax / customer / employee IDs
    r"(?<![a-z0-9])(cpr|ssn|tin|cvr|pnr|nin|pasnr|passport)(?![a-z0-9])",
    r"(?<![a-z0-9])(cpr.?nr|cpr.?no|cpr.?id|kunde.?nr|kunde.?id|client.?id|customer.?id)(?![a-z0-9])",
    r"(?<![a-z0-9])(klient|medarbejder|employee|driver.?licen[sc]e|user.?id|bruger.?id)(?![a-z0-9])",
    # Names & contact info (English, Danish, Greenlandic "ateq" = name)
    r"(?<![a-z0-9])(name|navn|fornavn|efternavn|mellemnavn|ateq|fullname|full.?name)(?![a-z0-9])",
    r"(?<![a-z0-9])(email|e.?mail|mail|phone|telefon|tlf|mobil|mobile)(?![a-z0-9])",
    r"(?<![a-z0-9])(addr|address|adresse|street|vej|vejnavn|postnr|zip|postal)(?![a-z0-9])",
    r"(?<![a-z0-9])(birth|dob|fodsel|foedsel|fødsel|foedselsdato|fødselsdato)(?![a-z0-9])",
    # Account / card / credential / compensation fields
    r"(?<![a-z0-9])(account|konto)[_\s.-]?(?:no|nr|num|number|id|key|holder|owner|haver|ejer)(?![a-z0-9])",
    r"(?<![a-z0-9_])(account|konto)(?![a-z0-9_])",
    r"(?<![a-z0-9])(kontonr|iban|bic|swift|reg.?nr|regnr)(?![a-z0-9])",
    r"(?<![a-z0-9])(card|kort|kortnr|pan|cvv|cvc|pin|secret|password|passwd|token|api.?key)(?![a-z0-9])",
    r"(?<![a-z0-9])(salary|loen|løn|indkomst|income)(?![a-z0-9])",
)


def compile_pii_patterns(extra_patterns: Sequence[str] = ()) -> list[re.Pattern[str]]:
    patterns = [*DEFAULT_PII_PATTERNS, *extra_patterns]
    return [re.compile(pattern, re.IGNORECASE) for pattern in patterns]


def is_pii_column_name(
    column_name: str,
    compiled_patterns: Sequence[re.Pattern[str]] | None = None,
) -> bool:
    patterns = compiled_patterns if compiled_patterns is not None else compile_pii_patterns()
    return any(pattern.search(column_name) for pattern in patterns)


def evaluate_top_n_eligibility(
    *,
    column_name: str,
    distinct_count: int | None,
    type_category: str,
    top_n_config: TopNConfig,
    column_override: ColumnRuleOverride | None = None,
    compiled_pii_patterns: Sequence[re.Pattern[str]] | None = None,
) -> tuple[bool, str | None]:
    """Return ``(eligible, skip_reason)`` for a column's Top-N profiling."""
    if not top_n_config.enabled:
        return False, "feature_disabled"
    if column_override is not None and column_override.include_top_n is False:
        return False, "yaml_disabled"
    if type_category == "other":
        return False, "unsupported_type"
    if distinct_count is None or distinct_count <= 0:
        return False, "no_non_null_values"

    explicit_allow = column_override is not None and column_override.include_top_n is True
    if not explicit_allow and is_pii_column_name(column_name, compiled_pii_patterns):
        return False, "pii_pattern"
    if not explicit_allow and distinct_count > top_n_config.max_distinct:
        return False, "high_cardinality"
    return True, None


def apply_k_anonymity(
    raw_rows: Sequence[tuple[str | None, int]],
    *,
    non_null_total: int,
    top_k: int,
    min_count_k_anonymity: int,
) -> list[dict[str, object]]:
    """Apply top-k truncation and collapse buckets below ``min_count_k_anonymity``.

    Returns flat dicts ready for ``fact_top_values``.
    """
    sorted_rows = sorted(raw_rows, key=lambda item: (-int(item[1]), str(item[0] or "")))
    kept: list[tuple[str, int, bool]] = []
    suppressed_sum = 0

    for val, cnt_raw in sorted_rows[:top_k]:
        cnt = int(cnt_raw)
        if cnt < min_count_k_anonymity:
            suppressed_sum += cnt
        else:
            text = ("" if val is None else str(val))[:255]
            kept.append((text, cnt, False))

    if suppressed_sum > 0:
        kept.append((SUPPRESSED_VALUE, suppressed_sum, True))

    denom = float(non_null_total) if non_null_total > 0 else 0.0
    results: list[dict[str, object]] = []
    for rank, (text, cnt, is_suppressed) in enumerate(kept, start=1):
        pct = round((cnt / denom) * 100.0, 4) if denom > 0 else 0.0
        results.append(
            {
                "value_rank": rank,
                "value_text": text,
                "value_count": cnt,
                "value_pct": pct,
                "is_suppressed": is_suppressed,
            }
        )
    return results
