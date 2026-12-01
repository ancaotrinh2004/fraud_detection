"""Tests for the warehouse settings loader (no Spark runtime required)."""

from __future__ import annotations

import pytest

from processing.spark_jobs.warehouse import load_warehouse_settings


@pytest.fixture(autouse=True)
def _creds(monkeypatch: pytest.MonkeyPatch) -> None:
    """Provide valid DB credentials for every test."""
    monkeypatch.setenv("POSTGRES_USER", "fraud")
    monkeypatch.setenv("POSTGRES_PASSWORD", "pw")


def test_defaults_and_jdbc_url(monkeypatch: pytest.MonkeyPatch) -> None:
    """Defaults fill host/port/db/schema and the JDBC URL is well-formed."""
    monkeypatch.delenv("POSTGRES_HOST", raising=False)
    monkeypatch.delenv("POSTGRES_PORT", raising=False)
    monkeypatch.delenv("POSTGRES_DB", raising=False)
    monkeypatch.delenv("GOLD_SCHEMA", raising=False)

    s = load_warehouse_settings()

    assert s.host == "postgres.data-platform.svc.cluster.local"
    assert s.port == 5432
    assert s.database == "fraud_warehouse"
    assert s.schema == "gold"
    assert s.jdbc_url == "jdbc:postgresql://postgres.data-platform.svc.cluster.local:5432/fraud_warehouse"
    assert s.jdbc_properties["driver"] == "org.postgresql.Driver"


def test_service_link_port_is_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    """A k8s service-link POSTGRES_PORT (tcp://ip:port) falls back to 5432."""
    monkeypatch.setenv("POSTGRES_PORT", "tcp://10.96.117.57:5432")

    assert load_warehouse_settings().port == 5432


def test_missing_credentials_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing DB credentials fail fast."""
    monkeypatch.delenv("POSTGRES_USER", raising=False)
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)

    with pytest.raises(RuntimeError, match="POSTGRES_USER"):
        load_warehouse_settings()
