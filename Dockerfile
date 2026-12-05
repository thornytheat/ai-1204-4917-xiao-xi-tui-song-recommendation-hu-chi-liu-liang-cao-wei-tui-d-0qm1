FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PUSH_GOV_HOST=0.0.0.0 \
    PUSH_GOV_PORT=8000 \
    PUSH_GOV_DB_PATH=/app/data/push_governor.sqlite3 \
    PUSH_GOV_POLICY_PATH=/app/configs/push_mutex_policy.json

WORKDIR /app

COPY pyproject.toml requirements.txt ./
COPY configs ./configs
COPY sample_data ./sample_data
COPY src ./src
COPY tests ./tests

RUN mkdir -p /app/data

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2)"

CMD ["python3", "-m", "push_ab_governor.api", "--host", "0.0.0.0", "--port", "8000"]
