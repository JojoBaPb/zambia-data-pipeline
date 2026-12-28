FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    LOG_JSON=true \
    DAGSTER_HOME=/app/dagster_home

WORKDIR /app
RUN useradd --create-home --uid 10001 appuser

# Dependencies first, so code changes don't reinstall everything (layer caching).
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY pyproject.toml .
COPY pipeline ./pipeline
COPY transform ./transform
COPY dashboard ./dashboard
COPY deploy/dagster.yaml ./dagster_home/dagster.yaml

# The warehouse and Dagster's run history live on volumes so they survive restarts.
RUN mkdir -p /app/data && chown -R appuser /app/data /app/dagster_home /app/transform
VOLUME ["/app/data", "/app/dagster_home"]
USER appuser

# One image, three jobs: the CLI (default), Dagster, and the dashboard (see docker-compose.yml)
ENTRYPOINT ["python", "-m", "pipeline"]
CMD ["runs"]
