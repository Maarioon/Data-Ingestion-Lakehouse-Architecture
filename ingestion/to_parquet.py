"""Load: convert one day of raw JSON to typed, partitioned Parquet using DuckDB."""
import argparse
import shutil
import sys
import time

import duckdb

from ingestion.common import LAKE, write_metrics

REQUIRED = {"id", "userId", "title", "body"}


def convert(dt: str) -> int:
    src = LAKE / "raw" / f"dt={dt}" / "posts.json"
    if not src.exists():
        raise FileNotFoundError(src)
    dest = LAKE / "bronze" / "posts" / f"dt={dt}"
    if dest.exists():  # idempotent: overwrite the partition
        shutil.rmtree(dest)
    dest.mkdir(parents=True)

    con = duckdb.connect()
    cols = {r[0] for r in con.execute("DESCRIBE SELECT * FROM read_json_auto(?)", [str(src)]).fetchall()}
    missing = REQUIRED - cols
    if missing:
        raise ValueError(f"raw data is missing required columns: {sorted(missing)}")

    con.execute(
        """
        COPY (
            SELECT CAST(id AS BIGINT)      AS post_id,
                   CAST(userId AS BIGINT)  AS user_id,
                   CAST(title AS VARCHAR)  AS title,
                   CAST(body AS VARCHAR)   AS body,
                   CAST(? AS DATE)         AS dt
            FROM read_json_auto(?)
        ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
        """,
        [dt, str(src), str(dest / "part-0.parquet")],
    )
    return con.execute("SELECT count(*) FROM read_parquet(?)", [str(dest / "part-0.parquet")]).fetchone()[0]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dt", required=True)
    args = ap.parse_args(argv)
    started = time.time()
    rows = convert(args.dt)
    write_metrics("to_parquet", rows, started)
    print(f"wrote {rows} rows to bronze/posts/dt={args.dt}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
