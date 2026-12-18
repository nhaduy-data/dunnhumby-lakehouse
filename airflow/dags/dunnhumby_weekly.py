"""Dunnhumby Lakehouse - Weekly Batch Orchestration DAG (TV4, Airflow 3).

Chuỗi 7 task tuyến tính:
land_week -> run_bronze -> check_bronze_dq -> run_silver -> check_silver_dq -> run_dbt_gold -> check_gold_dq

Chế độ chạy qua biến môi trường PIPELINE_MODE:
- stub    : 7 task in số tuần (Ngày 2)
- dq_mock : 4 task ETL stub, 3 task DQ chạy thật dq_checks.run() trên bảng giả Iceberg (Ngày 4)
- real    : Chạy thật toàn bộ pipeline (Ngày 6-7)
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

WEEK_1_START = pendulum.datetime(2024, 1, 1, tz="UTC")
PIPELINE_MODE = os.environ.get("PIPELINE_MODE", "dq_mock").strip().lower()
JOBS_DIR = os.environ.get("CAPSTONE_JOBS_DIR", "/opt/airflow/jobs")
INGEST_SCRIPT = os.environ.get("LAND_WEEK_SCRIPT", "/opt/airflow/scripts/land_week.py")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_PROFILES_DIR = os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")
ALERT_LOG_PATH = Path(os.environ.get("ALERT_LOG_PATH", "/opt/airflow/logs/alerts/failures.log"))


def resolve_week_no(context: dict) -> int:
    """Ưu tiên week_no từ dag_run.conf / params; nếu không có thì tính từ logical_date."""
    dag_run = context.get("dag_run")
    conf = (dag_run.conf or {}) if dag_run else {}
    params = context.get("params") or {}

    explicit = conf.get("week_no") if conf.get("week_no") is not None else params.get("week_no")
    if explicit is not None:
        week_no = int(explicit)
    else:
        logical_date = context["logical_date"].in_timezone("UTC")
        week_no = (logical_date - WEEK_1_START).days // 7 + 1

    if not (1 <= week_no <= 102):
        raise ValueError(f"week_no={week_no} ngoài phạm vi hợp lệ 1..102")
    return week_no


def _get_spark():
    from pyspark.sql import SparkSession

    remote = os.environ.get("SPARK_REMOTE", "sc://spark:15002")
    return SparkSession.builder.remote(remote).getOrCreate()


def _run_dq(layer: str, week_no: int) -> int:
    for d in (str(Path(__file__).resolve().parent), JOBS_DIR):
        if d not in sys.path:
            sys.path.insert(0, d)
    import dq_checks

    spark = _get_spark()
    try:
        dq_checks.run(spark, layer, week_no)
    except ValueError as exc:
        raise AirflowFailException(str(exc)) from exc
    finally:
        spark.stop()
    return week_no


def notify_failure(context: dict) -> None:
    """Ghi log cảnh báo lỗi có cấu trúc ra file alerts/failures.log."""
    ti = context.get("ti")
    dag_id = ti.dag_id if ti else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    run_id = context.get("run_id", "unknown_run")
    exception = context.get("exception", "unknown_error")
    try:
        week_no = resolve_week_no(context)
    except Exception:
        week_no = "unknown"

    timestamp = datetime.now(timezone.utc).isoformat()
    message = (
        f"[{timestamp}] ALERT | dag_id={dag_id} | task_id={task_id} | "
        f"run_id={run_id} | week_no={week_no} | error={exception}\n"
    )
    ALERT_LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
    with ALERT_LOG_PATH.open("a", encoding="utf-8") as f:
        f.write(message)
    print(message.strip())


@dag(
    dag_id="dunnhumby_weekly",
    description="Weekly batch lakehouse pipeline for dunnhumby (landing -> bronze -> silver -> gold + DQ gates)",
    schedule="0 0 * * 1",
    start_date=WEEK_1_START,
    end_date=WEEK_1_START.add(weeks=101),
    catchup=False,
    max_active_runs=1,
    params={
        "week_no": Param(
            default=None,
            type=["null", "integer"],
            minimum=1,
            maximum=102,
            description="Số tuần cần chạy (1-102). Để trống để tự tính từ logical_date.",
        )
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "on_failure_callback": notify_failure,
    },
    tags=["dunnhumby", "lakehouse", "tv4"],
)
def dunnhumby_weekly():

    @task
    def land_week() -> int:
        ctx = get_current_context()
        week_no = resolve_week_no(ctx)
        if PIPELINE_MODE in ("stub", "dq_mock"):
            print(f"[{PIPELINE_MODE.upper()}] land_week: week={week_no:03d}")
            return week_no
        conf = (ctx.get("dag_run").conf or {}) if ctx.get("dag_run") else {}
        if conf.get("skip_landing"):
            print(f"[REAL] land_week: skip_landing=True, dùng sẵn file landing của tuần {week_no:03d}")
            return week_no
        subprocess.run(["python", INGEST_SCRIPT, "--week", str(week_no)], check=True)
        return week_no

    @task
    def run_bronze(week_no: int) -> int:
        if PIPELINE_MODE in ("stub", "dq_mock"):
            print(f"[{PIPELINE_MODE.upper()}] run_bronze: week={week_no:03d}")
            return week_no
        if JOBS_DIR not in sys.path:
            sys.path.insert(0, JOBS_DIR)
        import bronze

        spark = _get_spark()
        try:
            bronze.run(spark, week=week_no)
        finally:
            spark.stop()
        return week_no

    @task(retries=0)
    def check_bronze_dq(week_no: int) -> int:
        if PIPELINE_MODE == "stub":
            print(f"[STUB] check_bronze_dq: week={week_no:03d}")
            return week_no
        return _run_dq("bronze", week_no)

    @task
    def run_silver(week_no: int) -> int:
        if PIPELINE_MODE in ("stub", "dq_mock"):
            print(f"[{PIPELINE_MODE.upper()}] run_silver: week={week_no:03d}")
            return week_no
        if JOBS_DIR not in sys.path:
            sys.path.insert(0, JOBS_DIR)
        import silver

        spark = _get_spark()
        try:
            silver.run(spark, week=week_no)
        finally:
            spark.stop()
        return week_no

    @task(retries=0)
    def check_silver_dq(week_no: int) -> int:
        if PIPELINE_MODE == "stub":
            print(f"[STUB] check_silver_dq: week={week_no:03d}")
            return week_no
        return _run_dq("silver", week_no)

    @task
    def run_dbt_gold(week_no: int) -> int:
        if PIPELINE_MODE in ("stub", "dq_mock"):
            print(f"[{PIPELINE_MODE.upper()}] run_dbt_gold: week={week_no:03d}")
            return week_no
        dbt_vars = json.dumps({"silver_schema": "silver", "week_no": week_no})
        subprocess.run(
            [
                "dbt",
                "build",
                "--project-dir",
                DBT_PROJECT_DIR,
                "--profiles-dir",
                DBT_PROFILES_DIR,
                "--target",
                "docker",
                "--threads",
                "1",
                "--vars",
                dbt_vars,
            ],
            check=True,
        )
        return week_no

    @task(retries=0)
    def check_gold_dq(week_no: int) -> int:
        if PIPELINE_MODE == "stub":
            print(f"[STUB] check_gold_dq: week={week_no:03d}")
            return week_no
        return _run_dq("gold", week_no)

    w = land_week()
    w = run_bronze(w)
    w = check_bronze_dq(w)
    w = run_silver(w)
    w = check_silver_dq(w)
    w = run_dbt_gold(w)
    check_gold_dq(w)


dunnhumby_weekly()
