import json

import pytest

from ingestion import ingest


def test_offline_sample_is_used_without_source_url():
    data = ingest.fetch(None)
    assert len(data) == 6 and {"id", "userId", "title", "body"} <= set(data[0])


def test_ingest_writes_partition_and_metrics(tmp_path, monkeypatch):
    monkeypatch.setattr("ingestion.common.LAKE", tmp_path)
    monkeypatch.setattr(ingest, "LAKE", tmp_path)
    monkeypatch.delenv("SOURCE_URL", raising=False)
    assert ingest.main(["--dt", "2026-12-18"]) == 0
    raw = json.loads((tmp_path / "raw" / "dt=2026-12-18" / "posts.json").read_text())
    assert len(raw) == 6
    prom = (tmp_path / "metrics" / "ingest.prom").read_text()
    assert 'lakehouse_rows_processed{step="ingest"} 6' in prom


def test_empty_source_refuses_to_write(tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, "LAKE", tmp_path)
    monkeypatch.setattr(ingest, "fetch", lambda url: [])
    assert ingest.main(["--dt", "2026-12-18"]) == 1
    assert not (tmp_path / "raw").exists()


def test_fetch_retries_then_raises(monkeypatch):
    calls = []

    def boom(*a, **k):
        calls.append(1)
        raise ingest.requests.ConnectionError("down")

    monkeypatch.setattr(ingest.requests, "get", boom)
    monkeypatch.setattr(ingest.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError):
        ingest.fetch("http://example.invalid", attempts=3)
    assert len(calls) == 3
