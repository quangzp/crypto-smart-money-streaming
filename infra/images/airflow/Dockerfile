# Airflow 3.2.2 — orchestration cho batch layer (Lambda): bronze → silver → gold → MLlib →
# đẩy serving view sang Cassandra. Mỗi task Spark là một SparkApplication (spark-operator).
# DAG đóng gói vào image (build context = gốc repo) → phiên bản DAG đi cùng phiên bản image,
# không cần git-sync/PVC RWX trên kind.
FROM apache/airflow:3.2.2-python3.12

COPY --chown=airflow:root platform/dags/ /opt/airflow/dags/
