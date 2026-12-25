"""Safe SQL identifier quoting and read-only custom SQL validation."""

from __future__ import annotations

import re

_FORBIDDEN_KEYWORDS_RE = re.compile(
    r"\b("
    r"INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT|REVOKE|"
    r"MERGE|CALL|EXEC|EXECUTE|COPY|INTO|REPLACE"
    r")\b",
    re.IGNORECASE,
)
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_SINGLE_QUOTED_STR_RE = re.compile(r"'(?:''|[^'])*'")
_START_READONLY_RE = re.compile(r"^\s*(SELECT|WITH)\b", re.IGNORECASE)


def quote_ident(identifier: str) -> str:
    """Safely double-quote a SQL identifier, escaping embedded double quotes."""
    if not identifier or "\x00" in identifier:
        raise ValueError(f"Invalid SQL identifier: {identifier!r}")
    escaped = identifier.replace('"', '""')
    return f'"{escaped}"'


def qualified_view(schema_name: str, view_name: str) -> str:
    return f"{quote_ident(schema_name)}.{quote_ident(view_name)}"


def _strip_comments_and_strings(sql: str) -> str:
    stripped = _BLOCK_COMMENT_RE.sub(" ", sql)
    stripped = _LINE_COMMENT_RE.sub(" ", stripped)
    stripped = _SINGLE_QUOTED_STR_RE.sub("''", stripped)
    return stripped


def validate_custom_sql(sql: str) -> str:
    """Ensure a custom check SQL query is a single read-only SELECT/WITH statement."""
    if not sql or not sql.strip():
        raise ValueError("Custom SQL check must not be empty.")
    cleaned = sql.strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    sanitized = _strip_comments_and_strings(cleaned)
    if ";" in sanitized:
        raise ValueError("Custom SQL check must contain exactly one statement (no ';').")
    if not _START_READONLY_RE.match(sanitized):
        raise ValueError("Custom SQL check must start with SELECT or WITH.")
    match = _FORBIDDEN_KEYWORDS_RE.search(sanitized)
    if match:
        raise ValueError(f"Forbidden SQL keyword in custom check: {match.group(1).upper()}")
    return cleaned


def validate_where_filter(where_filter: str | None) -> str | None:
    """Validate an optional WHERE predicate (without leading WHERE keyword)."""
    if where_filter is None:
        return None
    cleaned = where_filter.strip()
    if not cleaned:
        return None
    sanitized = _strip_comments_and_strings(cleaned)
    if ";" in sanitized:
        raise ValueError("where_filter must not contain ';'.")
    match = _FORBIDDEN_KEYWORDS_RE.search(sanitized)
    if match:
        raise ValueError(f"Forbidden SQL keyword in where_filter: {match.group(1).upper()}")
    if re.match(r"^\s*WHERE\b", sanitized, re.IGNORECASE):
        raise ValueError("where_filter must omit the leading 'WHERE' keyword.")
    return cleaned
