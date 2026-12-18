"""Extract: pull records from the source API and land them untouched as raw JSON."""
import argparse
import json
import os
import sys
import time

import requests

from ingestion.common import LAKE, write_metrics

SAMPLE = os.path.join(os.path.dirname(__file__), "..", "data", "sample_posts.json")


def fetch(url: str | None, attempts: int = 3, timeout: int = 20) -> list[dict]:
    if not url:  # offline / local development
        with open(SAMPLE, encoding="utf-8") as fh:
            return json.load(fh)
    last: Exception | None = None
    for i in range(attempts):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            data = r.json()
            if not isinstance(data, list):
                raise ValueError("expected a JSON array from source")
            return data
        except (requests.RequestException, ValueError) as exc:
            last = exc
            time.sleep(2 ** i)
    raise RuntimeError(f"source unavailable after {attempts} attempts: {last}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dt", required=True, help="partition date, YYYY-MM-DD")
    args = ap.parse_args(argv)

    started = time.time()
    records = fetch(os.environ.get("SOURCE_URL"))
    if not records:
        print("source returned no records; refusing to write an empty partition", file=sys.stderr)
        return 1

    out = LAKE / "raw" / f"dt={args.dt}"
    out.mkdir(parents=True, exist_ok=True)
    (out / "posts.json").write_text(json.dumps(records), encoding="utf-8")
    write_metrics("ingest", len(records), started)
    print(f"ingested {len(records)} records -> {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
