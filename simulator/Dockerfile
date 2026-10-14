FROM python:3.12-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 SIM_DB_PATH=/data/simulator.db
WORKDIR /app
COPY simulator/ /src/simulator/
RUN pip install --no-cache-dir /src/simulator && rm -rf /src
COPY config/ /app/config/
RUN useradd -u 10001 -m sim && mkdir -p /data && chown sim /data
USER 10001
EXPOSE 8000 8001
CMD ["uvicorn", "simulator.server.app:data_app", "--host", "0.0.0.0", "--port", "8000"]
