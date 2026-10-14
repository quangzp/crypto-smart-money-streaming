FROM python:3.12-slim-bookworm

ARG SPARK_VERSION=3.5.9
ARG SPARK_SHA512=66097faf48b12f8673dc13256a44d731c27c86a5831cd8ca930c6fd9dd9bdf31d40593095e959461351d55da1a8e3ad5ed95e0b4b51bea87ca3989ab002ea8ce
ARG DELTA_VERSION=3.3.2
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG SCC_VERSION=3.5.1
ARG GRAPHFRAMES_VERSION=0.9.3
ARG HADOOP_AWS_VERSION=3.3.4
ARG AWS_SDK_BUNDLE_VERSION=1.12.262

ENV SPARK_HOME=/opt/spark \
    JAVA_HOME=/usr/lib/jvm/java-17-openjdk \
    PYSPARK_PYTHON=python3 \
    PYTHONUNBUFFERED=1 \
    PATH=/opt/spark/bin:/opt/spark/sbin:$PATH

RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless tini procps curl bash; \
    ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /usr/lib/jvm/java-17-openjdk; \
    rm -rf /var/lib/apt/lists/*

RUN --mount=type=bind,from=apache,source=spark-${SPARK_VERSION}-bin-hadoop3.tgz,target=/tmp/spark.tgz \
    set -eux; \
    echo "${SPARK_SHA512}  /tmp/spark.tgz" | sha512sum -c -; \
    tar -xzf /tmp/spark.tgz -C /opt; \
    mv "/opt/spark-${SPARK_VERSION}-bin-hadoop3" /opt/spark; \
    cp /opt/spark/kubernetes/dockerfiles/spark/entrypoint.sh /opt/entrypoint.sh; \
    cp /opt/spark/kubernetes/dockerfiles/spark/decom.sh /opt/decom.sh; \
    chmod 0755 /opt/entrypoint.sh /opt/decom.sh; \
    rm -rf /opt/spark/examples/src /opt/spark/data /opt/spark/R /opt/spark/yarn

RUN set -eux; \
    M=https://repo1.maven.org/maven2; J=/opt/spark/jars; \
    for a in \
      "io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar" \
      "io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar" \
      "org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar" \
      "org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar" \
      "org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar" \
      "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar" \
      "com/datastax/spark/spark-cassandra-connector-assembly_2.12/${SCC_VERSION}/spark-cassandra-connector-assembly_2.12-${SCC_VERSION}.jar" \
      "io/graphframes/graphframes-spark3_2.12/${GRAPHFRAMES_VERSION}/graphframes-spark3_2.12-${GRAPHFRAMES_VERSION}.jar" \
      "org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar" \
      "com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar" \
    ; do curl -fsSL -o "$J/$(basename "$a")" "$M/$a"; done

RUN set -eux; \
    pip install --no-cache-dir numpy==1.26.4 pandas==2.2.3 pyarrow==17.0.0 setuptools==75.8.0; \
    pip install --no-cache-dir --no-deps "delta-spark==${DELTA_VERSION}" "graphframes-py==${GRAPHFRAMES_VERSION}"

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

RUN groupadd -g 185 spark && useradd -u 185 -g spark -m -d /home/spark -s /bin/bash spark \
    && mkdir -p /opt/spark/work-dir && chown -R spark:spark /opt/spark/work-dir

WORKDIR /opt/spark/work-dir
USER 185
ENTRYPOINT ["/opt/entrypoint.sh"]
