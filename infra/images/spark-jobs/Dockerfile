ARG SPARK_IMAGE=smart-money/spark:3.5.9-2
FROM ${SPARK_IMAGE}

USER root
RUN pip install --no-cache-dir "pydantic>=2.9" "pyyaml>=6.0" "httpx>=0.27" "tenacity>=9.0" "prometheus-client>=0.20"
COPY platform/src/smplatform /opt/app/smplatform
COPY config /opt/app/config
ENV PYTHONPATH=/opt/app:${PYTHONPATH} \
    LABELS_PATH=/opt/app/config/seed_addresses.yaml \
    MANUAL_LABELS=/opt/app/config/manual_labels.yaml \
    GOLD_CONFIG=/opt/app/config/gold.yaml
USER 185
