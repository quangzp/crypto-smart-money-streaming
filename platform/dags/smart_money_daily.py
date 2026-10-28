from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG

DEFAULTS = {"retries": 2, "retry_delay": timedelta(minutes=10)}

with DAG(
    dag_id="smart_money_daily",
    start_date=datetime(2026, 10, 1),
    schedule="30 1 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["batch", "delta"],
) as dag:
    wallets = SparkKubernetesOperator(
        task_id="gold_wallets",
        namespace="smart-money",
        application_file="spark/batch_job.yaml",
        params={"job": "wallets", "script": "processing/batch/wallets.py"},
        kubernetes_conn_id="kubernetes_default",
        delete_on_termination=True,
        get_logs=True,
    )
    analytics = SparkKubernetesOperator(
        task_id="analytics",
        namespace="smart-money",
        application_file="spark/batch_job.yaml",
        params={"job": "analytics", "script": "processing/batch/analytics.py"},
        kubernetes_conn_id="kubernetes_default",
        delete_on_termination=True,
        get_logs=True,
    )
    wallets >> analytics
