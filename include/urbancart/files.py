"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import csv
import datetime as dt
import re
from pathlib import Path

_SALES_FILE_RE = re.compile(r"^(.+?)(?:_v(\d+))?\.csv$", re.IGNORECASE)


def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    """T1. {store_id: path} of the files that count for this business day (DATASET.md §2)."""
    day_dir = Path(landing_dir) / "sales" / business_date.isoformat()
    if not day_dir.is_dir():
        return {}

    best: dict[str, tuple[int, Path]] = {}
    for entry in day_dir.iterdir():
        if not entry.is_file():
            continue
        if entry.stat().st_size == 0:
            continue
        m = _SALES_FILE_RE.fullmatch(entry.name)
        if not m:
            continue
        store_id = m.group(1).upper()
        version = int(m.group(2)) if m.group(2) is not None else 1
        prev = best.get(store_id)
        if prev is None or version > prev[0]:
            best[store_id] = (version, entry)

    return {sid: best[sid][1] for sid in sorted(best)}


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    """T2. Sorted ids of the stores that are open on this business day (landing/stores.csv)."""
    stores_path = Path(landing_dir) / "stores.csv"
    result: list[str] = []
    with open(stores_path, newline="", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            opened_on = dt.date.fromisoformat(row["opened_on"].strip())
            closed_raw = row["closed_on"].strip()
            closed_on = dt.date.fromisoformat(closed_raw) if closed_raw else None
            if opened_on <= business_date and (closed_on is None or business_date < closed_on):
                result.append(row["store_id"].strip().upper())
    return sorted(result)


def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    """T2. True when files from at least `min_share` of the expected stores have arrived."""
    expected = expected_stores(landing_dir, business_date)
    if not expected:
        return True
    found = list_sales_files(landing_dir, business_date)
    arrived = sum(1 for sid in expected if sid in found)
    return (arrived / len(expected)) >= min_share
