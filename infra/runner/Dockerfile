# spark-runner: runs the Prefect flows and submits Spark jobs to the Spark master (spec 005).
# The Spark driver runs here (client mode); executors only run JVM code, so the Spark
# master/worker containers need no Python and no copy of this project.
FROM python:3.12-slim-bookworm

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ORC-07: dependency jars are downloaded at build time with pinned versions (curl -f fails on 404)
ARG MAVEN=https://repo1.maven.org/maven2
RUN mkdir -p /opt/spark-jars && cd /opt/spark-jars \
    && for path in \
        org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.0/spark-sql-kafka-0-10_2.12-3.5.0.jar \
        org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.0/spark-token-provider-kafka-0-10_2.12-3.5.0.jar \
        org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
        org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
        org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
        com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
        org/wildfly/openssl/wildfly-openssl/1.0.7.Final/wildfly-openssl-1.0.7.Final.jar; \
       do curl -fsSLO --retry 6 --retry-delay 5 --retry-all-errors "$MAVEN/$path"; done

COPY src ./src
ENV PYTHONPATH=/app/src
RUN echo "SPARK_JARS=$(ls /opt/spark-jars/*.jar | paste -sd, -)" > /etc/spark-jars.env
CMD ["/bin/sh", "-c", ". /etc/spark-jars.env && export SPARK_JARS && exec python -m masterflow.flows.serve"]
