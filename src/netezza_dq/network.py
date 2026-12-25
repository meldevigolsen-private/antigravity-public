"""Proxy normalization, TLS CA bundle validation, and secret redaction helpers."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

_PROXY_USERINFO_RE = re.compile(r"(https?://)([^/\s]+)@([^/@\s]+)", re.IGNORECASE)
_PWD_RE = re.compile(r"(?i)\b(PWD|PASSWORD)\s*=\s*([^;]+)")
_AZURE_KEY_RE = re.compile(r"(?i)\b(AccountKey|SharedAccessSignature)\s*=\s*([^;\s]+)")
_SIG_PARAM_RE = re.compile(r"(?i)([?&;]sig=)([^&\s;]+)")


def normalize_proxy_url(raw_url: str | None) -> str | None:
    """Return an RFC 3986-safe proxy URL, percent-encoding literal '@' in userinfo.

    Corporate proxies such as Fortinet often accept ``http://user@domain@host:80``.
    Standard URL parsers treat the first '@' as the host delimiter and fail.
    Splitting on the *last* '@' in the authority and encoding userinfo fixes this
    without double-encoding already escaped sequences like ``%40``.
    """
    if raw_url is None:
        return None
    url = raw_url.strip()
    if not url:
        return None

    if "://" in url:
        scheme, rest = url.split("://", 1)
    else:
        scheme, rest = "http", url

    authority, sep, tail = rest.partition("/")
    if "@" in authority:
        userinfo, hostport = authority.rsplit("@", 1)
        if ":" in userinfo:
            user, password = userinfo.split(":", 1)
            encoded_userinfo = f"{quote(user, safe='%')}:{quote(password, safe='%')}"
        else:
            encoded_userinfo = quote(userinfo, safe="%")
        authority = f"{encoded_userinfo}@{hostport}"

    parsed = urlsplit(f"{scheme}://{authority}{sep}{tail}")
    if not parsed.hostname:
        raise ValueError(f"Invalid proxy URL (missing hostname): {redact_secret(raw_url)}")
    return urlunsplit(parsed)


def redact_secret(text: str) -> str:
    """Mask proxy credentials, ODBC passwords, and Azure keys/SAS signatures."""
    if not text:
        return text
    masked = _PROXY_USERINFO_RE.sub(r"\1***@\3", text)
    masked = _PWD_RE.sub(r"\1=***", masked)
    masked = _AZURE_KEY_RE.sub(r"\1=***", masked)
    masked = _SIG_PARAM_RE.sub(r"\1***", masked)
    return masked


def resolve_ca_bundle(ca_bundle_path: str | None) -> str | bool:
    """Validate an optional PEM CA bundle path; never disable TLS verification."""
    if ca_bundle_path is None or not ca_bundle_path.strip():
        return True
    path = Path(ca_bundle_path.strip()).expanduser()
    if not path.is_file():
        raise FileNotFoundError(
            f"AZURE_CA_BUNDLE points to a missing file: {path}. "
            "Export the corporate root CA PEM file or unset AZURE_CA_BUNDLE."
        )
    return str(path.resolve())


def build_proxy_dict(
    http_proxy: str | None = None,
    https_proxy: str | None = None,
) -> dict[str, str]:
    """Build a requests/azure-core compatible proxies dict with normalized URLs."""
    proxies: dict[str, str] = {}
    norm_http = normalize_proxy_url(http_proxy)
    norm_https = normalize_proxy_url(https_proxy)
    if norm_http:
        proxies["http"] = norm_http
    if norm_https:
        proxies["https"] = norm_https
    elif norm_http:
        # Many corporate HTTP proxies handle HTTPS CONNECT on the same http:// URL.
        proxies["https"] = norm_http
    return proxies


def build_azure_transport_kwargs(
    http_proxy: str | None = None,
    https_proxy: str | None = None,
    ca_bundle_path: str | None = None,
) -> dict[str, Any]:
    """Return kwargs safe to pass to ``BlobServiceClient``."""
    kwargs: dict[str, Any] = {
        "connection_verify": resolve_ca_bundle(ca_bundle_path),
    }
    proxies = build_proxy_dict(http_proxy=http_proxy, https_proxy=https_proxy)
    if proxies:
        kwargs["proxies"] = proxies
    return kwargs


def apply_normalized_proxy_env(
    http_proxy: str | None = None,
    https_proxy: str | None = None,
    no_proxy: str | None = None,
) -> None:
    """Write normalized proxy environment variables for child libraries."""
    norm_http = normalize_proxy_url(http_proxy)
    norm_https = normalize_proxy_url(https_proxy)
    if norm_http:
        os.environ["HTTP_PROXY"] = norm_http
    if norm_https:
        os.environ["HTTPS_PROXY"] = norm_https
    if no_proxy and no_proxy.strip():
        os.environ["NO_PROXY"] = no_proxy.strip()
