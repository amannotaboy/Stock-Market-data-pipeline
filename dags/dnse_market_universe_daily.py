from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.python import PythonSensor

from stock_market.collector import run_market_universe_daily
from stock_market.spark_orchestration import (
    spark_application_succeeded,
    submit_spark_application,
)


with DAG(
    dag_id="dnse_market_universe_daily",
    description=(
        "Collect the discovered DNSE stock universe and 1-minute OHLCV for "
        "market breadth and cross-sectional analysis"
    ),
    start_date=pendulum.datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    schedule="30 17 * * 1-5",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "stock-market-project",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=2),
    },
    tags=["dnse", "market-universe", "minute-ohlcv", "batch"],
) as dag:
    collect_universe_and_minute_ohlcv = PythonOperator(
        task_id="collect_universe_and_minute_ohlcv",
        python_callable=run_market_universe_daily,
    )

    submit_spark_lakehouse = PythonOperator(
        task_id="submit_spark_lakehouse",
        python_callable=submit_spark_application,
        op_kwargs={"manifest_path": "/opt/airflow/k8s/spark-ohlcv.yaml"},
    )

    wait_for_spark_lakehouse = PythonSensor(
        task_id="wait_for_spark_lakehouse",
        python_callable=spark_application_succeeded,
        op_kwargs={
            "application_name": "{{ ti.xcom_pull(task_ids='submit_spark_lakehouse') }}",
            "namespace": "default",
        },
        poke_interval=30,
        timeout=7200,
        mode="reschedule",
    )

    export_dashboard = BashOperator(
        task_id="export_dashboard",
        bash_command="python /opt/airflow/scripts/export_dashboard_data.py",
    )
    publish_dashboard = BashOperator(
        task_id="publish_dashboard",
        bash_command="python /opt/airflow/scripts/publish_dashboard_data.py",
    )

    (collect_universe_and_minute_ohlcv >> submit_spark_lakehouse >> wait_for_spark_lakehouse
     >> export_dashboard >> publish_dashboard)
