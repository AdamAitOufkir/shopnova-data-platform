FROM docker.io/apache/spark:3.5.7-python3@sha256:936ff39fd63e2bb5ed064f0fbe1518198473f1cdbfa2f863d087a9a8e58116ba AS spark
FROM python:3.11-slim-bookworm@sha256:a83ba18aef0f865b1a4a611c2cf460fe446f2795673bbb9fe43be570439e3b39
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    SPARK_LOCAL_IP=127.0.0.1 AWS_REGION=us-east-1 \
    SPARK_HOME=/opt/spark \
    PYTHONPATH=/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
WORKDIR /app
COPY pipelines/silver/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
# Resolve compatible jars at build time; jobs need no Maven access at runtime.
RUN python - <<'PY'
from pathlib import Path
from urllib.request import urlretrieve
import hashlib
jars = Path('/opt/spark/jars')
for coordinate in ('org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar', 'org/apache/iceberg/iceberg-aws-bundle/1.10.0/iceberg-aws-bundle-1.10.0.jar', 'org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar'):
    target = jars / coordinate.split('/')[-1]
    url = 'https://repo.maven.apache.org/maven2/' + coordinate
    urlretrieve(url, target)
    checksum = target.with_suffix('.sha1')
    urlretrieve(url + '.sha1', checksum)
    assert hashlib.sha1(target.read_bytes()).hexdigest() == checksum.read_text().strip().split()[0]
    checksum.unlink()
PY
RUN useradd --create-home silver
COPY pipelines ./pipelines
COPY tests ./tests
USER silver
CMD ["python", "-m", "pipelines.silver.silver_job"]
