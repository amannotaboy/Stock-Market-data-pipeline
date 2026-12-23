"""Queue calendar repairs, using the same IDs as scripts/refresh.py."""
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

REQUEST = Path("/opt/airflow/data/dashboard/repair-until.txt")
TARGET = "dnse_market_universe_daily"


def queue_windows(**context):
    import sys
    from datetime import date
    from airflow.api.common.trigger_dag import trigger_dag
    from airflow.exceptions import DagRunAlreadyExists
    from airflow.utils import timezone
    from airflow.models.dagrun import DagRun

    sys.path.insert(0, "/opt/airflow/scripts")
    from check_snapshot import active, missing_windows

    import json
    from symbol_coverage import unregistered_windows
    root = active()
    if not (root / "metadata.json").exists():
        print("No published snapshot yet")
        return 0
    if context["run_id"].startswith("scheduled__"):
        # Only gaps bounded by a published observation are eligible automatically.
        until = date.fromisoformat(json.loads((root / "metadata.json").read_text())["last_trade_date"])
    else:
        requested = context["dag_run"].conf.get("until") or REQUEST.read_text(encoding="utf-8-sig").strip()
        until = date.fromisoformat(requested)
    now = pendulum.now("Asia/Ho_Chi_Minh")
    cutoff = now.date() - timedelta(days=int((now.hour, now.minute) < (17, 30)))
    if until > cutoff:
        raise ValueError("Requested window is still open")
    windows = missing_windows(root, until)
    registered = [r.run_id for r in DagRun.find(dag_id=TARGET)]
    windows = unregistered_windows(windows, registered)
    for conf in windows:
        run_id = f"manual__repair_{conf['from_date']}_{conf['to_date']}"
        try:
            trigger_dag(dag_id=TARGET, run_id=run_id, conf=conf,
                        execution_date=timezone.utcnow(), replace_microseconds=False)
            print(f"Queued {run_id}")
        except DagRunAlreadyExists:
            print(f"Already registered: {run_id}")
    return len(windows)


with DAG(
    dag_id="dnse_repair_windows",
    description="Queue missing market days from the published calendar or a manual cutoff.",
    start_date=pendulum.datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    schedule="30 21 * * 1-5",
    is_paused_upon_creation=False,
    catchup=False,
    max_active_runs=1,
    tags=["dnse", "backfill"],
) as dag:
    queue = PythonOperator(task_id="queue_windows", python_callable=queue_windows,
                           retries=2, retry_delay=timedelta(minutes=1))
