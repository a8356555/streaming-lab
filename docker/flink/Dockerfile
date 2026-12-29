# Image for the Flink scenarios (tests_flink/). Separate from the app image:
# PyFlink needs a JRE and about 1 GB of Python and Java libraries the landing job does not use.
# Build context is the repo root (see docker-compose.yml, profile "flink").
FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
    && apt-get clean \
    && find /var/lib/apt/lists -type f -delete

WORKDIR /app
COPY docker/flink/requirements.txt docker/flink/constraints.txt /tmp/flink/
RUN pip install --no-cache-dir -r /tmp/flink/requirements.txt -c /tmp/flink/constraints.txt

# Kafka connector for Flink 1.20 (the downloads page lists 3.4.0 for 1.20.x).
# The sha256 was computed from a copy whose sha1 matched the .sha1 file on Maven Central.
ADD --checksum=sha256:b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar \
    /usr/local/lib/python3.11/site-packages/pyflink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar
RUN chmod 644 /usr/local/lib/python3.11/site-packages/pyflink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar

COPY pyproject.toml ./
COPY src ./src
RUN pip install --no-cache-dir --no-deps -e .

ENV PYTHONUNBUFFERED=1
CMD ["sleep", "infinity"]
