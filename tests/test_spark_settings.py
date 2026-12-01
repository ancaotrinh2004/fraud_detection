"""Tests for the Spark storage settings loader (no Spark runtime required)."""

from __future__ import annotations

import pytest

from processing.spark_jobs.settings import load_storage_settings


def test_load_storage_settings_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Env vars populate every field and defaults fill the paths."""
    monkeypatch.setenv("MINIO_ENDPOINT_URL", "http://localhost:9000")
    monkeypatch.setenv("MINIO_ACCESS_KEY", "key")
    monkeypatch.setenv("MINIO_SECRET_KEY", "secret")
    monkeypatch.delenv("RAW_TRANSACTIONS_PATH", raising=False)
    monkeypatch.delenv("BRONZE_TRANSACTIONS_PATH", raising=False)

    settings = load_storage_settings()

    assert settings.access_key == "key"
    assert settings.raw_path == "s3a://raw-transactions/offline"
    assert settings.bronze_path == "s3a://lakehouse/bronze/raw_transactions"
    assert settings.endpoint_host == "localhost:9000"
    assert settings.ssl_enabled is False


def test_https_endpoint_sets_ssl(monkeypatch: pytest.MonkeyPatch) -> None:
    """An https endpoint enables SSL and strips the scheme for S3A."""
    monkeypatch.setenv("MINIO_ENDPOINT_URL", "https://minio.example.com")
    monkeypatch.setenv("MINIO_ACCESS_KEY", "k")
    monkeypatch.setenv("MINIO_SECRET_KEY", "s")

    settings = load_storage_settings()

    assert settings.ssl_enabled is True
    assert settings.endpoint_host == "minio.example.com"


def test_missing_credentials_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing MinIO credentials fail fast with a clear error."""
    monkeypatch.delenv("MINIO_ACCESS_KEY", raising=False)
    monkeypatch.delenv("MINIO_SECRET_KEY", raising=False)

    with pytest.raises(RuntimeError, match="MINIO_ACCESS_KEY"):
        load_storage_settings()
