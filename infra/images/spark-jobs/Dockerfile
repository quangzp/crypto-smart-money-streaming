# Image job Spark = runtime Spark (infra/images/spark) + code smplatform + danh bạ ví.
# Tách khỏi image runtime: đổi code job không phải build lại Spark/JDK/jar (layer nặng được cache).
#   stream : local:///opt/app/smplatform/stream/job.py
#   batch  : local:///opt/app/smplatform/batch/daily.py · analytics.py
ARG SPARK_IMAGE=smart-money/spark:3.5.9-2
FROM ${SPARK_IMAGE}

USER root
RUN pip install --no-cache-dir "pydantic>=2.9" "pyyaml>=6.0" "httpx>=0.27" "tenacity>=9.0"
COPY platform/src/smplatform /opt/app/smplatform
COPY config /opt/app/config
ENV PYTHONPATH=/opt/app:${PYTHONPATH} \
    LABELS_PATH=/opt/app/config/seed_addresses.yaml
USER 185
