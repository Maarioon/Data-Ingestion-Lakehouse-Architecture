import json

import pytest

duckdb = pytest.importorskip("duckdb")

from ingestion import to_parquet  # noqa: E402


def seed(tmp_path, rows):
    d = tmp_path / "raw" / "dt=2026-12-18"
    d.mkdir(parents=True)
    (d / "posts.json").write_text(json.dumps(rows))


def test_convert_types_and_counts(tmp_path, monkeypatch):
    monkeypatch.setattr(to_parquet, "LAKE", tmp_path)
    seed(tmp_path, [{"id": 1, "userId": 7, "title": "a", "body": "b"}, {"id": 2, "userId": 7, "title": "c", "body": "d"}])
    assert to_parquet.convert("2026-12-18") == 2
    out = tmp_path / "bronze" / "posts" / "dt=2026-12-18" / "part-0.parquet"
    row = duckdb.connect().execute("SELECT post_id, user_id, typeof(dt) FROM read_parquet(?) ORDER BY post_id", [str(out)]).fetchall()
    assert row[0] == (1, 7, "DATE")


def test_rerun_overwrites_partition(tmp_path, monkeypatch):
    monkeypatch.setattr(to_parquet, "LAKE", tmp_path)
    seed(tmp_path, [{"id": 1, "userId": 1, "title": "a", "body": "b"}])
    to_parquet.convert("2026-12-18")
    assert to_parquet.convert("2026-12-18") == 1


def test_missing_required_column_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(to_parquet, "LAKE", tmp_path)
    seed(tmp_path, [{"id": 1, "title": "a", "body": "b"}])
    with pytest.raises(ValueError, match="userId"):
        to_parquet.convert("2026-12-18")
