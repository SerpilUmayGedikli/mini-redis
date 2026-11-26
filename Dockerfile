# Mini Redis has no third-party runtime dependencies, so the image is just the
# slim Python base plus our package: no build stage or pip install needed.
# PYTHON_IMAGE can point at a registry mirror or another Python >= 3.11 image.
ARG PYTHON_IMAGE=python:3.12-slim
FROM ${PYTHON_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MINI_REDIS_HOST=0.0.0.0 \
    MINI_REDIS_PORT=6379 \
    MINI_REDIS_DATA_DIR=/data

WORKDIR /app

# Run as an unprivileged numeric UID that owns only the data directory. A
# numeric UID needs no useradd and lets Kubernetes verify runAsNonRoot.
ARG APP_UID=10001
RUN mkdir -p /data && chown ${APP_UID}:${APP_UID} /data

COPY mini_redis ./mini_redis
COPY main.py ./

USER ${APP_UID}:${APP_UID}
VOLUME ["/data"]
EXPOSE 6379

# Uses the same env vars as the server, so a custom MINI_REDIS_PORT still works.
HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD python -c "import os,sys; from mini_redis.healthcheck import main; sys.exit(main(['--port', os.environ.get('MINI_REDIS_PORT', '6379')]))"

# Exec form: the Python process is PID 1 and receives SIGTERM from
# `docker stop`, which triggers a graceful shutdown and a final snapshot.
ENTRYPOINT ["python", "-m", "mini_redis"]
