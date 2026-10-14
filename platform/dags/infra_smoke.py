from datetime import datetime

from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.sdk import DAG

with DAG(
    dag_id="infra_smoke_spark_pi",
    start_date=datetime(2026, 10, 1),
    schedule=None,
    catchup=False,
    tags=["infra", "smoke"],
) as dag:
    SparkKubernetesOperator(
        task_id="spark_pi",
        namespace="smart-money",
        application_file="spark/spark_pi.yaml",
        kubernetes_conn_id="kubernetes_default",
        delete_on_termination=True,
        get_logs=True,
    )
