"""Đối soát mỗi đêm: tải ATA/ATD mới, so với sự kiện, dựng bảng và kiểm tra bằng dbt."""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

ROOT = os.environ.get("AIS_PROJECT_DIR") or str(Path(__file__).resolve().parents[2])
DBT = "--project-dir reconcile/dbt --profiles-dir reconcile/dbt"

with DAG(
    "doi_soat_moi_dem",
    schedule="0 2 * * *",                   # 02:00 UTC
    start_date=datetime(2026, 12, 26),
    catchup=False,                          # mỗi lần chạy đã tính lại 3 ngày gần nhất
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5), "execution_timeout": timedelta(minutes=30)},
) as dag:
    tai = BashOperator(task_id="tai_port_calls", cwd=ROOT,
                       bash_command=".venv/bin/python -m survey.fetch_calls --days 5")
    so_sanh = BashOperator(task_id="so_voi_ata_atd", cwd=ROOT,
                           bash_command=".venv/bin/python -m reconcile.export --days 3")
    dung_bang = BashOperator(task_id="dbt_build", cwd=ROOT, bash_command=f".venv/bin/dbt build {DBT}")
    tai >> so_sanh >> dung_bang
