"""Tests for config loading, proxy %40 normalization, CA validation, and redaction."""

from __future__ import annotations

from pathlib import Path

import pytest

from netezza_dq.config import RuntimeSecrets, load_rules, load_settings
from netezza_dq.network import (
    build_azure_transport_kwargs,
    normalize_proxy_url,
    redact_secret,
    resolve_ca_bundle,
)


def test_normalize_proxy_encodes_at_in_userinfo() -> None:
    raw = "http://user01@example.org@proxy.internal.local:80"
    assert normalize_proxy_url(raw) == "http://user01%40example.org@proxy.internal.local:80"


def test_normalize_proxy_no_double_encoding() -> None:
    already = "http://user01%40example.org@proxy.internal.local:80"
    assert normalize_proxy_url(already) == already


def test_normalize_proxy_with_password_containing_at() -> None:
    raw = "http://user@domain:p@ssword@proxy.local:8080"
    assert normalize_proxy_url(raw) == "http://user%40domain:p%40ssword@proxy.local:8080"


def test_normalize_proxy_empty_returns_none() -> None:
    assert normalize_proxy_url(None) is None
    assert normalize_proxy_url("   ") is None


def test_redact_secret_masks_all_sensitive_tokens() -> None:
    msg = (
        "proxy=http://alice%40bank.example@proxy:80 "
        "PWD=SuperSecret;AccountKey=AbCdEf123==;sig=xyz987&sv=2024"
    )
    redacted = redact_secret(msg)
    assert "alice" not in redacted
    assert "SuperSecret" not in redacted
    assert "AbCdEf123==" not in redacted
    assert "xyz987" not in redacted
    assert "***" in redacted


def test_resolve_ca_bundle_validates_existing_file(tmp_path: Path) -> None:
    assert resolve_ca_bundle(None) is True
    assert resolve_ca_bundle("") is True

    pem = tmp_path / "root-ca.pem"
    pem.write_text("-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n")
    assert resolve_ca_bundle(str(pem)) == str(pem.resolve())

    with pytest.raises(FileNotFoundError):
        resolve_ca_bundle(str(tmp_path / "missing.pem"))


def test_build_azure_transport_kwargs_uses_http_proxy_for_https(tmp_path: Path) -> None:
    pem = tmp_path / "corp.pem"
    pem.write_text("cert")
    kwargs = build_azure_transport_kwargs(
        http_proxy="http://svc@domain@proxy.local:80",
        ca_bundle_path=str(pem),
    )
    assert kwargs["connection_verify"] == str(pem.resolve())
    assert kwargs["proxies"]["http"] == "http://svc%40domain@proxy.local:80"
    assert kwargs["proxies"]["https"] == "http://svc%40domain@proxy.local:80"


def test_env_and_example_yaml_loaders(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env_file = tmp_path / "test.env"
    env_file.write_text("DQ_ENV=test\nNETEZZA_PORT=5480\nNETEZZA_USER=tester\n")
    monkeypatch.delenv("DQ_ENV", raising=False)
    secrets = RuntimeSecrets.from_env(env_file)
    assert secrets.dq_env == "test"
    assert secrets.netezza_port == 5480
    assert secrets.netezza_user == "tester"

    settings = load_settings(Path("config/settings.example.yaml"))
    rules = load_rules(Path("config/rules.example.yaml"))
    assert settings.execution.max_workers == 3
    assert rules.get_view_rule("core", "v_accounts").freshness_column == "UPDATED_AT"
