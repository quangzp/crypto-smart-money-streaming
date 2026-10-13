"""DAG batch layer hằng ngày: restate chỉ số chính thức → phân tích nâng cao.

    daily_metrics (smplatform/batch/daily.py)  →  analytics (smplatform/batch/analytics.py)

- 01:30 UTC mỗi ngày (sau khi speed layer đã có đủ dữ liệu của ngày trước)
- retries 2, cách 10 phút: lỗi tạm (pod bị evict, node Spot bị thu hồi) tự chạy lại
- max_active_runs=1: 2 lần restate không được ghi đè chồng lên nhau
"""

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
    tags=["batch", "lambda"],
) as dag:
    daily = SparkKubernetesOperator(
        task_id="daily_metrics",
        namespace="smart-money",
        application_file="spark/batch_job.yaml",
        params={"job": "daily", "script": "batch/daily.py"},
        kubernetes_conn_id="kubernetes_default",
        delete_on_termination=True,
        get_logs=True,
    )
    analytics = SparkKubernetesOperator(
        task_id="analytics",
        namespace="smart-money",
        application_file="spark/batch_job.yaml",
        params={"job": "analytics", "script": "batch/analytics.py"},
        kubernetes_conn_id="kubernetes_default",
        delete_on_termination=True,
        get_logs=True,
    )
    daily >> analytics
