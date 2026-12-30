FROM python:3.11-slim-bookworm
WORKDIR /app
COPY pipelines/quality/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
COPY pipelines/quality ./pipelines/quality
RUN mkdir -p /data && chown 1000:1000 /data
USER 1000
CMD ["soda", "scan", "-d", "gold", "-c", "/app/pipelines/quality/configuration.yml", "/app/pipelines/quality/checks.yml"]
