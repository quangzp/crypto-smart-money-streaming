# Image ứng dụng platform (build context = gốc repo):
#   python -m smplatform.ingest.poller          — Data API → Kafka transfers.v1
#   python -m smplatform.ingest.market_poller   — Binance → Kafka market.v1
#   python -m smplatform.serve                  — Metrics API + frontend tĩnh (/)
# Multi-stage: Node chỉ dùng để build frontend, image chạy không chứa node_modules.

FROM node:22-alpine AS web
WORKDIR /web
COPY platform/web/package.json platform/web/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY platform/web/ ./
RUN npm run build

FROM python:3.12-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    LABELS_PATH=/app/config/seed_addresses.yaml \
    WEB_DIR=/app/web
WORKDIR /app
COPY platform/ /src/platform/
RUN pip install --no-cache-dir "/src/platform[ingest,serve]" && rm -rf /src
COPY config/ /app/config/
COPY --from=web /web/dist /app/web
RUN useradd -u 10001 -m app
USER 10001
EXPOSE 8080 9108
CMD ["python", "-m", "smplatform.serve"]
