"""Extra tests for T1-T7 and the 14-day + late-file flow."""
from __future__ import annotations

import datetime as dt
import os
import shutil
from decimal import Decimal
from pathlib import Path

import pytest

from urbancart import files, parsing, report, transform, warehouse

LANDING = Path(__file__).resolve().parents[1] / "data" / "landing"
LANDING_LATE = Path(__file__).resolve().parents[1] / "data" / "landing_late"
D = dt.date.fromisoformat
DSN = os.environ.get("URBANCART_TEST_DSN")


def test_list_sales_files_edge_cases(tmp_path):
    day_dir = tmp_path / "sales" / "2026-12-05"
    day_dir.mkdir(parents=True)
    (day_dir / "s01.csv").write_text("h\n", encoding="utf-8")
    (day_dir / "S01_v2.csv").write_text("h\n", encoding="utf-8")
    (day_dir / "S01_v10.csv").write_text("h\n", encoding="utf-8")
    (day_dir / "S02.csv").write_text("", encoding="utf-8")  # 0 bytes -> ignored
    (day_dir / "S03.csv.part").write_text("h\n", encoding="utf-8")
    (day_dir / "README.txt").write_text("hi\n", encoding="utf-8")

    found = files.list_sales_files(tmp_path, D("2026-12-05"))
    assert list(found.keys()) == ["S01"]
    assert found["S01"].name == "S01_v10.csv"
    assert files.list_sales_files(tmp_path, D("2099-01-01")) == {}


def test_expected_stores_closed_boundary():
    # S13 closed_on = 2026-12-08 -> expected on Dec 7, not on Dec 8
    assert "S13" in files.expected_stores(LANDING, D("2026-12-07"))
    assert "S13" not in files.expected_stores(LANDING, D("2026-12-08"))


def test_parsing_edge_cases():
    assert parsing.parse_sold_at("2026-12-05T14:40:47+05:00") == dt.datetime(2026, 12, 5, 14, 40, 47, tzinfo=parsing.TZ)
    assert parsing.parse_decimal("-2.5") == Decimal("-2.5")
    assert parsing.parse_decimal("0,848") == Decimal("0.848")
    for bad in ["12 500", "1,234,567", "abc", "-", "", "1.2.3"]:
        with pytest.raises(ValueError):
            parsing.parse_decimal(bad)

    assert parsing.parse_qty("-2", "pcs") == Decimal("-2")
    assert parsing.parse_qty("0,5", "kg") == Decimal("0.5")
    with pytest.raises(ValueError):
        parsing.parse_qty("0", "kg")
    with pytest.raises(ValueError):
        parsing.parse_qty("1.5", "pcs")

    assert parsing.parse_discount("0,15") == Decimal("0.15")
    for bad_d in ["-0.1", "1", "1.0", "100%", "120%"]:
        with pytest.raises(ValueError):
            parsing.parse_discount(bad_d)


def test_read_sales_file_reject_order_and_duplicates(tmp_path):
    csv_path = tmp_path / "S01.csv"
    csv_path.write_text(
        "receipt_id,line_no,sold_at,sku,qty,unit_price,discount,payment\n"
        "R1,1,not-a-ts,BAD,0,-1,200%,cash\n"
        "R2,1,2026-12-04 10:00:00,BAD,0,-1,200%,cash\n"
        "R3,1,2026-12-05 10:00:00,NO-SKU,0,-1,200%,cash\n"
        "R4,1,2026-12-05 10:00:00, sku-1 ,1.5,-1,200%,cash\n"
        "R5,1,2026-12-05 10:00:00,SKU-1,2,0,200%,cash\n"
        "R6,1,2026-12-05 10:00:00,SKU-1,2,1000,100%,cash\n"
        "R7,1,2026-12-05 10:00:00, sku-1 ,2,1000,10%,card\n"
        "R7,1,2026-12-05 10:00:00, sku-1 ,2,1000,10%,card\n"
        "R8R,1,2026-12-06 01:30:00,SKU-2,-0.5,2000,,cash\n",
        encoding="utf-8",
    )
    catalog = {"SKU-1": "pcs", "SKU-2": "kg"}
    b = transform.read_sales_file(csv_path, D("2026-12-05"), catalog)
    assert b.rows_read == 9
    assert b.duplicates == 1
    assert b.rejects == [
        (2, "BAD_TIMESTAMP"),
        (3, "WRONG_DATE"),
        (4, "UNKNOWN_SKU"),
        (5, "BAD_QTY"),
        (6, "BAD_PRICE"),
        (7, "BAD_DISCOUNT"),
    ]
    assert len(b.rows) == 2
    assert b.rows[0]["amount"] == Decimal("1800.00")
    assert b.rows[0]["payment"] == "CARD"
    assert b.rows[1]["amount"] == Decimal("-1000.00")


@pytest.mark.skipif(not DSN, reason="set URBANCART_TEST_DSN to run DB tests")
def test_full_14_day_pipeline_and_late_file(tmp_path):
    import psycopg2

    conn = psycopg2.connect(DSN)
    try:
        with conn.cursor() as cur:
            cur.execute("DROP SCHEMA IF EXISTS urbancart CASCADE")
        conn.commit()
        warehouse.create_tables(conn)

        catalog = transform.load_catalog(LANDING)
        failed_days: list[tuple[dt.date, list[str]]] = []
        dec6_report = None

        for d_num in range(1, 15):
            day = dt.date(2026, 12, d_num)
            expected = files.expected_stores(LANDING, day)
            found = files.list_sales_files(LANDING, day)
            batches = {
                s: transform.read_sales_file(p, day, catalog)
                for s, p in found.items()
                if s in set(expected)
            }
            warehouse.load_sales(conn, day, batches)
            problems = warehouse.check_quality(conn, day, 0.05)
            if problems:
                failed_days.append((day, problems))
                continue
            warehouse.build_daily_summary(conn, day)
            rep = report.build_report(conn, day, expected, found)
            if day == D("2026-12-06"):
                dec6_report = rep

        # Exactly one day fails check_quality on public dataset
        assert len(failed_days) == 1
        assert dec6_report is not None
        assert dec6_report["missing_stores"] == ["S04"]
        assert dec6_report["rows_loaded"] == 11142
        assert dec6_report["rows_rejected"] == 95
        assert dec6_report["net_amount"] == "868830033.48"

        # Simulate late file for 2026-12-10 (S10.csv) in a temp copy of landing
        tmp_landing = tmp_path / "landing"
        shutil.copytree(LANDING, tmp_landing)
        day10 = D("2026-12-10")
        assert "S10" not in files.list_sales_files(tmp_landing, day10)
        shutil.copy2(
            LANDING_LATE / "sales" / "2026-12-10" / "S10.csv",
            tmp_landing / "sales" / "2026-12-10" / "S10.csv",
        )
        expected10 = files.expected_stores(tmp_landing, day10)
        found10 = files.list_sales_files(tmp_landing, day10)
        batches10 = {
            s: transform.read_sales_file(p, day10, catalog)
            for s, p in found10.items()
            if s in set(expected10)
        }
        warehouse.load_sales(conn, day10, batches10)
        assert warehouse.check_quality(conn, day10, 0.05) == []
        warehouse.build_daily_summary(conn, day10)
        rep10 = report.build_report(conn, day10, expected10, found10)
        assert "S10" in rep10["loaded_stores"]
        assert "S10" not in rep10["missing_stores"]
    finally:
        conn.close()
