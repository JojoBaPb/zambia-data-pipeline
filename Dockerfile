FROM python:3.14-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    LOG_JSON=true

WORKDIR /app
RUN useradd --create-home --uid 10001 appuser

# Dependencies first, so code changes don't reinstall everything (layer caching).
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY pipeline ./pipeline

# The warehouse lives on a volume so it survives container restarts.
RUN mkdir -p /app/data && chown appuser /app/data
VOLUME ["/app/data"]
USER appuser

ENTRYPOINT ["python", "-m", "pipeline"]
CMD ["runs"]
