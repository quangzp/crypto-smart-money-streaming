FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY config/ config/
COPY batch/ batch/

RUN pip install --no-cache-dir ./batch && rm -rf /app/batch

CMD ["python", "-c", "import smbatch, smbatch.gold.reconcile; print('smbatch image ok')"]
