"""Chu kỳ luồng Batching (``tasks/fault-tolerance-plan.md`` GĐ3).

Thứ tự và lệnh **phải khớp** ``smbatch.pipeline.STEPS`` (``batch/tests/test_pipeline.py`` kiểm;
image Airflow không cài smbatch nên không import được, phải chép lại).

Chịu lỗi:
- ``retries=3``: mọi bước idempotent nên chạy lại an toàn (xem ``smbatch.pipeline``).
- Bước ``gate`` không retry: bị chặn (mã 3) là lỗi dữ liệu, cần người quyết.
- **Một writer/bảng Delta (D7):** ``max_active_runs=1``; các bước ghi lake chạy trong pool
  ``lake_writer`` 1 slot (``airflow pools set lake_writer 1 "Delta single writer"``); bản thân job
  còn giữ advisory lock Postgres (``smbatch.lakelock``) nên chạy tay song song cũng bị chặn.

Image: Variable ``smbatch_image`` (``batch/Dockerfile.spark``, cài ``smbatch[spark]`` + config).
Cấu hình: Secret ``smbatch-env`` (``MINIO_*``, ``POSTGRES_DSN``, ``CASSANDRA_*``, ``API_BASE_URL``,
đường dẫn lake ``BRONZE_URI``/``SILVER_URI``/``GOLD_URI``/...).
"""

from datetime import datetime, timedelta

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

# (task, module, args, ghi lake?) — giống smbatch.pipeline.STEPS
STEPS = [
    ("prices", "smbatch.prices.job", [], True),
    ("ingest", "smbatch.ingest.batch_ingest_cli", ["--once"], False),
    ("bronze", "smbatch.ingest.bronze_loader_cli", ["--once"], True),
    ("silver", "smbatch.silver.job", ["--available-now"], True),
    ("gate", "smbatch.verify", ["gate"], False),
    ("gold", "smbatch.gold.job", [], True),
    ("publish", "smbatch.gold.publish", [], False),
    ("finalize", "smbatch.gold.finalize", [], False),
    ("verify", "smbatch.verify", ["check"], False),
]
NO_RETRY = {"gate"}
RESOURCES = k8s.V1ResourceRequirements(
    requests={"cpu": "500m", "memory": "1536Mi"},
    limits={"cpu": "2", "memory": "2560Mi"},
)
# Cho phép chạy trên máy Spot: 6 máy data hết chỗ thì Cluster Autoscaler bật máy batch-spot
SPOT_TOLERATIONS = [
    k8s.V1Toleration(key="smart-money.io/spot", operator="Equal", value="true", effect="NoSchedule")
]

DEFAULTS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
}

with DAG(
    dag_id="smart_money_batch",
    start_date=datetime(2026, 11, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    tags=["batch", "delta", "fault-tolerance"],
) as dag:
    previous = None
    for name, module, args, writes_lake in STEPS:
        task = KubernetesPodOperator(
            task_id=name,
            name=f"smbatch-{name}",
            namespace="smart-money",
            image="{{ var.value.smbatch_image }}",
            cmds=["python", "-m", module],
            arguments=args,
            env_from=[k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name="smbatch-env"))],
            env_vars={"SPARK_MASTER": "local[2]", "AIRFLOW_RUN_ID": "{{ run_id }}"},
            container_resources=RESOURCES,
            tolerations=SPOT_TOLERATIONS,
            pool="lake_writer" if writes_lake else "default_pool",
            retries=0 if name in NO_RETRY else DEFAULTS["retries"],
            get_logs=True,
            on_finish_action="delete_pod",
            kubernetes_conn_id="kubernetes_default",
        )
        if previous is not None:
            previous >> task
        previous = task
