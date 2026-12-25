"""T7: the daily report that operations reads every morning."""
from __future__ import annotations

import datetime as dt
from decimal import Decimal
from pathlib import Path


def build_report(conn, business_date: dt.date, expected: list[str], files: dict) -> dict:
    """T7. The report dict of DATASET.md §5."""
    expected_sorted = sorted(expected)
    expected_set = set(expected_sorted)
    ignored_files = sorted(
        Path(path).name for sid, path in files.items() if sid not in expected_set
    )

    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT store_id, rows_loaded, rows_rejected, duplicates
            FROM urbancart.load_audit
            WHERE business_date = %s
            ORDER BY store_id
            """,
            (business_date,),
        )
        audit_rows = cur.fetchall()

        cur.execute(
            """
            SELECT reason, COUNT(*)
            FROM urbancart.rejects
            WHERE business_date = %s
            GROUP BY reason
            ORDER BY reason
            """,
            (business_date,),
        )
        reject_rows = cur.fetchall()

        cur.execute(
            """
            SELECT COALESCE(SUM(net_amount), 0)
            FROM urbancart.daily_store_sales
            WHERE business_date = %s
            """,
            (business_date,),
        )
        net_sum = cur.fetchone()[0]

    loaded_stores = sorted(r[0] for r in audit_rows)
    loaded_set = set(loaded_stores)
    missing_stores = sorted(sid for sid in expected_sorted if sid not in loaded_set)

    rows_loaded = sum(int(r[1]) for r in audit_rows)
    rows_rejected = sum(int(r[2]) for r in audit_rows)
    duplicates = sum(int(r[3]) for r in audit_rows)

    rejects_by_reason = {str(reason): int(cnt) for reason, cnt in reject_rows}
    net_amount_str = f"{Decimal(net_sum).quantize(Decimal('0.01')):.2f}"

    return {
        "business_date": business_date.isoformat(),
        "expected_stores": expected_sorted,
        "loaded_stores": loaded_stores,
        "missing_stores": missing_stores,
        "ignored_files": ignored_files,
        "rows_loaded": rows_loaded,
        "rows_rejected": rows_rejected,
        "duplicates": duplicates,
        "rejects_by_reason": rejects_by_reason,
        "net_amount": net_amount_str,
    }
