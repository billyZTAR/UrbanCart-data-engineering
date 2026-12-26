"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report. Requirements: TASKS.md, T8-T10.

Tasks:   [wait_for_sales, create_tables] >> load_sales >> check_quality >> build_daily_summary >> write_report
"""
from __future__ import annotations

import datetime as dt
from zoneinfo import ZoneInfo

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task

TASHKENT_TZ = ZoneInfo("Asia/Tashkent")


def _business_date(logical_date: dt.datetime) -> dt.date:
    return logical_date.astimezone(TASHKENT_TZ).date() - dt.timedelta(days=1)


def _sales_ready_callable(**context) -> bool:
    from urbancart import files

    landing_dir = Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")
    min_share = float(Variable.get("urbancart_min_store_share", default="0.8"))
    day = _business_date(context["logical_date"])
    return files.sales_ready(landing_dir, day, min_share)


with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 12, 2, tz="Asia/Tashkent"),
    end_date=pendulum.datetime(2026, 12, 15, 6, 0, tz="Asia/Tashkent"),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": dt.timedelta(minutes=5),
    },
    tags=["urbancart"],
) as dag:
    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=_sales_ready_callable,
        mode="reschedule",
        poke_interval=600,
        timeout=10800,
    )

    @task(task_id="create_tables")
    def create_tables_task() -> None:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import warehouse

        conn = PostgresHook(postgres_conn_id="urbancart_dw").get_conn()
        try:
            warehouse.create_tables(conn)
        finally:
            conn.close()

    @task(task_id="load_sales")
    def load_sales_task(**context) -> dict:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import files, transform, warehouse

        landing_dir = Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")
        day = _business_date(context["logical_date"])
        expected = set(files.expected_stores(landing_dir, day))
        found = files.list_sales_files(landing_dir, day)
        catalog = transform.load_catalog(landing_dir)

        batches = {
            store_id: transform.read_sales_file(path, day, catalog)
            for store_id, path in found.items()
            if store_id in expected
        }

        conn = PostgresHook(postgres_conn_id="urbancart_dw").get_conn()
        try:
            warehouse.load_sales(conn, day, batches)
        finally:
            conn.close()

        return {
            "business_date": day.isoformat(),
            "stores": len(batches),
            "rows_loaded": sum(len(b.rows) for b in batches.values()),
        }

    @task(task_id="check_quality", retries=0)
    def check_quality_task(**context) -> list[str]:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import warehouse

        max_reject_rate = float(Variable.get("urbancart_max_reject_rate", default="0.05"))
        day = _business_date(context["logical_date"])

        conn = PostgresHook(postgres_conn_id="urbancart_dw").get_conn()
        try:
            problems = warehouse.check_quality(conn, day, max_reject_rate)
        finally:
            conn.close()

        if problems:
            raise AirflowFailException(
                f"Data quality gate failed for {day.isoformat()}: {', '.join(problems)}"
            )
        return problems

    @task(task_id="build_daily_summary")
    def build_daily_summary_task(**context) -> None:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import warehouse

        day = _business_date(context["logical_date"])

        conn = PostgresHook(postgres_conn_id="urbancart_dw").get_conn()
        try:
            warehouse.build_daily_summary(conn, day)
        finally:
            conn.close()

    @task(task_id="write_report")
    def write_report_task(**context) -> str:
        import json
        from pathlib import Path
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        from urbancart import files, report

        landing_dir = Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")
        reports_dir = Path(Variable.get("urbancart_reports_dir", default="/opt/airflow/reports"))
        day = _business_date(context["logical_date"])

        expected = files.expected_stores(landing_dir, day)
        found = files.list_sales_files(landing_dir, day)

        conn = PostgresHook(postgres_conn_id="urbancart_dw").get_conn()
        try:
            daily_report = report.build_report(conn, day, expected, found)
        finally:
            conn.close()

        reports_dir.mkdir(parents=True, exist_ok=True)
        out_path = reports_dir / f"{day.isoformat()}.json"
        out_path.write_text(json.dumps(daily_report, indent=2) + "\n", encoding="utf-8")
        return str(out_path)

    t_create = create_tables_task()
    t_load = load_sales_task()
    t_quality = check_quality_task()
    t_summary = build_daily_summary_task()
    t_report = write_report_task()

    [wait_for_sales, t_create] >> t_load >> t_quality >> t_summary >> t_report
