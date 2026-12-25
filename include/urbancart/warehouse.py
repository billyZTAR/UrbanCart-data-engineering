"""T5-T7: load a business date into the warehouse, build the mart, run the quality checks.
`conn` is a DB-API connection, e.g. PostgresHook(postgres_conn_id="urbancart_dw").get_conn()."""
from __future__ import annotations

import datetime as dt

SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS urbancart;
CREATE TABLE IF NOT EXISTS urbancart.sales_lines (
    business_date date          NOT NULL,
    store_id      text          NOT NULL,
    receipt_id    text          NOT NULL,
    line_no       integer       NOT NULL,
    sold_at       timestamptz   NOT NULL,
    sku           text          NOT NULL,
    qty           numeric(10,3) NOT NULL,
    unit_price    numeric(12,2) NOT NULL,
    discount      numeric(4,3)  NOT NULL,
    amount        numeric(14,2) NOT NULL,
    payment       text,
    PRIMARY KEY (store_id, receipt_id, line_no)
);
CREATE INDEX IF NOT EXISTS sales_lines_date ON urbancart.sales_lines (business_date);
CREATE TABLE IF NOT EXISTS urbancart.rejects (
    business_date date    NOT NULL,
    store_id      text    NOT NULL,
    file_name     text    NOT NULL,
    line_number   integer NOT NULL,
    reason        text    NOT NULL
);
CREATE TABLE IF NOT EXISTS urbancart.load_audit (
    business_date date    NOT NULL,
    store_id      text    NOT NULL,
    file_name     text    NOT NULL,
    rows_read     integer NOT NULL,
    rows_loaded   integer NOT NULL,
    rows_rejected integer NOT NULL,
    duplicates    integer NOT NULL,
    loaded_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (business_date, store_id)
);
CREATE TABLE IF NOT EXISTS urbancart.daily_store_sales (
    business_date  date          NOT NULL,
    store_id       text          NOT NULL,
    receipts       integer       NOT NULL,
    items          numeric(12,3) NOT NULL,
    gross_amount   numeric(16,2) NOT NULL,
    refunds_amount numeric(16,2) NOT NULL,
    net_amount     numeric(16,2) NOT NULL,
    PRIMARY KEY (business_date, store_id)
);
"""


def create_tables(conn) -> None:
    """Given."""
    with conn.cursor() as cur:
        cur.execute(SCHEMA_SQL)
    conn.commit()


def _bulk_insert(cur, sql_values_template: str, sql_executemany: str, rows: list[tuple]) -> None:
    if not rows:
        return
    if cur.__class__.__module__.startswith("psycopg2"):
        from psycopg2.extras import execute_values
        execute_values(cur, sql_values_template, rows, page_size=1000)
    else:
        cur.executemany(sql_executemany, rows)


def load_sales(conn, business_date: dt.date, batches: dict) -> None:
    """T5. Write sales_lines, rejects and load_audit for this business day. Safe to re-run;
    one transaction."""
    sales_rows: list[tuple] = []
    reject_rows: list[tuple] = []
    audit_rows: list[tuple] = []

    for store_id in sorted(batches):
        batch = batches[store_id]
        audit_rows.append((
            business_date,
            store_id,
            batch.file_name,
            batch.rows_read,
            len(batch.rows),
            len(batch.rejects),
            batch.duplicates,
        ))
        for r in batch.rows:
            sales_rows.append((
                business_date,
                store_id,
                r["receipt_id"],
                r["line_no"],
                r["sold_at"],
                r["sku"],
                r["qty"],
                r["unit_price"],
                r["discount"],
                r["amount"],
                r["payment"],
            ))
        for line_number, reason in batch.rejects:
            reject_rows.append((
                business_date,
                store_id,
                batch.file_name,
                line_number,
                reason,
            ))

    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM urbancart.sales_lines WHERE business_date = %s", (business_date,))
            cur.execute("DELETE FROM urbancart.rejects WHERE business_date = %s", (business_date,))
            cur.execute("DELETE FROM urbancart.load_audit WHERE business_date = %s", (business_date,))

            _bulk_insert(
                cur,
                """
                INSERT INTO urbancart.sales_lines (
                    business_date, store_id, receipt_id, line_no, sold_at,
                    sku, qty, unit_price, discount, amount, payment
                ) VALUES %s
                """,
                """
                INSERT INTO urbancart.sales_lines (
                    business_date, store_id, receipt_id, line_no, sold_at,
                    sku, qty, unit_price, discount, amount, payment
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                sales_rows,
            )
            _bulk_insert(
                cur,
                """
                INSERT INTO urbancart.rejects (
                    business_date, store_id, file_name, line_number, reason
                ) VALUES %s
                """,
                """
                INSERT INTO urbancart.rejects (
                    business_date, store_id, file_name, line_number, reason
                ) VALUES (%s, %s, %s, %s, %s)
                """,
                reject_rows,
            )
            _bulk_insert(
                cur,
                """
                INSERT INTO urbancart.load_audit (
                    business_date, store_id, file_name, rows_read,
                    rows_loaded, rows_rejected, duplicates
                ) VALUES %s
                """,
                """
                INSERT INTO urbancart.load_audit (
                    business_date, store_id, file_name, rows_read,
                    rows_loaded, rows_rejected, duplicates
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                audit_rows,
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def build_daily_summary(conn, business_date: dt.date) -> None:
    """T6. (Re)build daily_store_sales for this business day."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM urbancart.daily_store_sales WHERE business_date = %s",
                (business_date,),
            )
            cur.execute(
                """
                INSERT INTO urbancart.daily_store_sales (
                    business_date, store_id, receipts, items,
                    gross_amount, refunds_amount, net_amount
                )
                SELECT
                    la.business_date,
                    la.store_id,
                    COUNT(DISTINCT sl.receipt_id) FILTER (WHERE sl.qty > 0)::integer AS receipts,
                    COALESCE(SUM(sl.qty) FILTER (WHERE sl.qty > 0), 0)::numeric(12,3) AS items,
                    COALESCE(SUM(sl.amount) FILTER (WHERE sl.qty > 0), 0)::numeric(16,2) AS gross_amount,
                    COALESCE(-SUM(sl.amount) FILTER (WHERE sl.qty < 0), 0)::numeric(16,2) AS refunds_amount,
                    COALESCE(SUM(sl.amount), 0)::numeric(16,2) AS net_amount
                FROM urbancart.load_audit la
                LEFT JOIN urbancart.sales_lines sl
                  ON sl.business_date = la.business_date
                 AND sl.store_id = la.store_id
                WHERE la.business_date = %s
                GROUP BY la.business_date, la.store_id
                ORDER BY la.store_id
                """,
                (business_date,),
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def check_quality(conn, business_date: dt.date, max_reject_rate: float) -> list[str]:
    """T7. [] when the day is fine, else e.g. ['HIGH_REJECTS:S08'] or ['NO_DATA']."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT store_id, rows_read, rows_rejected
            FROM urbancart.load_audit
            WHERE business_date = %s
            ORDER BY store_id
            """,
            (business_date,),
        )
        rows = cur.fetchall()

    if not rows:
        return ["NO_DATA"]

    problems: list[str] = []
    for store_id, rows_read, rows_rejected in rows:
        if rows_read > 0 and (rows_rejected / rows_read) > max_reject_rate:
            problems.append(f"HIGH_REJECTS:{store_id}")
    return problems
