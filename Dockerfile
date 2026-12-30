FROM python:3.12-slim@sha256:9e01bf1ae5db7649a236da7be1e94ffbbbdd7a93f867dd0d8d5720d9e1f89fab
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --create-home app
COPY shopnova ./shopnova
COPY sql ./sql
COPY scripts ./scripts
COPY pipelines ./pipelines
COPY tests ./tests
COPY gunicorn.conf.py .
USER app
EXPOSE 8000
CMD ["sh", "-c", "python -m shopnova.init_db && python -m shopnova.seed && exec gunicorn --config gunicorn.conf.py 'shopnova:create_app()'"]
