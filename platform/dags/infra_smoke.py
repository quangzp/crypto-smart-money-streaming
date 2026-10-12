"""Smoke DAG hạ tầng: Airflow (KubernetesExecutor) → SparkApplication (spark-operator).

Chứng minh chuỗi orchestration của batch layer chạy thông: task Airflow tạo SparkApplication,
operator dựng driver/executor pod, task chờ job xong và stream log driver. DAG nghiệp vụ thật
(bronze → silver → gold → MLlib → Cassandra) sẽ dùng cùng khuôn này.

Image Spark lấy từ Airflow Variable `spark_image` (env AIRFLOW_VAR_SPARK_IMAGE, đặt theo môi trường
trong infra/helm/airflow/values-<env>.yaml) → cùng DAG chạy được ở staging lẫn prod.
"""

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
