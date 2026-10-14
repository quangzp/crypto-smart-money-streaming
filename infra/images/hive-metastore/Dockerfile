FROM eclipse-temurin:8-jre-jammy

ARG HADOOP_VERSION=3.3.6
ARG HADOOP_SHA512=de3eaca2e0517e4b569a88b63c89fae19cb8ac6c01ff990f1ff8f0cc0f3128c8e8a23db01577ca562a0e0bb1b4a3889f8c74384e609cd55e537aada3dcaa9f8a
ARG HIVE_VERSION=3.1.3
ARG HIVE_SHA256=0c9b6a6359a7341b6029cc9347435ee7b379f93846f779d710b13f795b54bb16
ARG PG_JDBC_VERSION=42.7.4
ARG JMX_EXPORTER_VERSION=1.0.1

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_LOG_DIR=/tmp/hadoop-logs \
    HIVE_HOME=/opt/hive \
    PATH=/opt/hive/bin:/opt/hadoop/bin:/opt/scripts:$PATH

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl netcat-openbsd procps \
    && rm -rf /var/lib/apt/lists/*

RUN --mount=type=bind,from=apache,source=hadoop-${HADOOP_VERSION}.tar.gz,target=/tmp/hadoop.tgz \
    set -eux; \
    echo "${HADOOP_SHA512}  /tmp/hadoop.tgz" | sha512sum -c -; \
    tar -xzf /tmp/hadoop.tgz -C /opt; \
    mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop; \
    T=/opt/hadoop/share/hadoop/tools/lib; \
    cp "$T"/hadoop-aws-*.jar "$T"/aws-java-sdk-bundle-*.jar /opt/hadoop/share/hadoop/common/lib/; \
    rm -rf /opt/hadoop/share/doc "$T" /opt/hadoop/share/hadoop/*/sources /opt/hadoop/share/hadoop/*/jdiff

RUN --mount=type=bind,from=apache,source=apache-hive-${HIVE_VERSION}-bin.tar.gz,target=/tmp/hive.tgz \
    set -eux; \
    echo "${HIVE_SHA256}  /tmp/hive.tgz" | sha256sum -c -; \
    tar -xzf /tmp/hive.tgz -C /opt; \
    mv "/opt/apache-hive-${HIVE_VERSION}-bin" /opt/hive; \
    rm -rf /opt/hive/examples /opt/hive/hcatalog /opt/hive/jdbc; \
    rm -f /opt/hive/lib/guava-*.jar; \
    cp /opt/hadoop/share/hadoop/common/lib/guava-*.jar /opt/hive/lib/; \
    rm -f /opt/hive/lib/log4j-slf4j-impl-*.jar; \
    curl -fsSL -o "/opt/hive/lib/postgresql-${PG_JDBC_VERSION}.jar" \
      "https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar"

RUN groupadd -g 1000 hive \
    && useradd -u 1000 -g hive -m -d /home/hive -s /bin/bash hive \
    && mkdir -p /opt/scripts /opt/jmx /tmp/hadoop-logs \
    && chown -R hive:hive /opt/hadoop/etc/hadoop /opt/hive/conf /tmp/hadoop-logs

RUN curl -fsSL -o /opt/jmx/jmx_prometheus_javaagent.jar \
      "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar"
COPY jmx-hms.yaml /opt/jmx/hms.yaml
COPY --chmod=0755 load-config.sh /opt/scripts/load-config.sh
COPY --chmod=0755 hms-entrypoint.sh /opt/scripts/hms-entrypoint.sh

USER 1000
WORKDIR /opt/hive
ENTRYPOINT ["/opt/scripts/hms-entrypoint.sh"]
CMD ["metastore"]
