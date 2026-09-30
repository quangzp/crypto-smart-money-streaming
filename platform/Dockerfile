FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

COPY config/ config/
COPY platform/ platform/

RUN pip install --no-cache-dir ./platform && rm -rf /app/platform

CMD ["python", "-c", "import smplatform, smplatform.contracts; print('platform image ok')"]
