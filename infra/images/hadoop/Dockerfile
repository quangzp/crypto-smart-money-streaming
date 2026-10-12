# Hadoop 3.3.6 đa kiến trúc (amd64 + arm64) cho HDFS trên K8s.
# Lý do tự build: image chính thức apache/hadoop chỉ có linux/amd64 → không chạy native trên
# Apple Silicon (kind node arm64). Image này cũng là base cho Hive Metastore (cùng Hadoop libs).
#
# Java 8: Hadoop 3.3.x hỗ trợ Java 8/11, nhưng Hive Metastore 3.1.3 (build FROM image này)
# chỉ hỗ trợ chính thức Java 8 → chọn 8 để dùng chung một base.
FROM eclipse-temurin:8-jre-jammy

ARG HADOOP_VERSION=3.3.6
ARG HADOOP_SHA512=de3eaca2e0517e4b569a88b63c89fae19cb8ac6c01ff990f1ff8f0cc0f3128c8e8a23db01577ca562a0e0bb1b4a3889f8c74384e609cd55e537aada3dcaa9f8a

ENV HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_LOG_DIR=/tmp/hadoop-logs \
    PATH=/opt/hadoop/bin:/opt/hadoop/sbin:/opt/scripts:$PATH

# curl + jq: script rack-awareness gọi K8s API · netcat: chờ peer sẵn sàng trong init container.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl jq netcat-openbsd procps \
    && rm -rf /var/lib/apt/lists/*

# Tarball lấy từ build context "apache" (scripts/build-images.sh tải sẵn trên host từ
# archive.apache.org): archive.apache.org chỉ tới được qua IPv6 từ một số mạng, Docker build chỉ
# có IPv4 → không tải trong build. Bind mount (không COPY) để tarball không thành layer.
# Bỏ share/doc và tools/lib (aws-sdk-bundle…) — HDFS daemon không dùng, giảm ~45% image.
RUN --mount=type=bind,from=apache,source=hadoop-${HADOOP_VERSION}.tar.gz,target=/tmp/hadoop.tgz \
    set -eux; \
    echo "${HADOOP_SHA512}  /tmp/hadoop.tgz" | sha512sum -c -; \
    tar -xzf /tmp/hadoop.tgz -C /opt; \
    mv "/opt/hadoop-${HADOOP_VERSION}" /opt/hadoop; \
    rm -rf /opt/hadoop/share/doc /opt/hadoop/share/hadoop/tools/lib/* \
           /opt/hadoop/share/hadoop/*/sources /opt/hadoop/share/hadoop/*/jdiff

# User "hadoop" (uid 1000) = HDFS superuser (NameNode chạy bằng user này).
RUN groupadd -g 1000 hadoop \
    && useradd -u 1000 -g hadoop -m -d /home/hadoop -s /bin/bash hadoop \
    && mkdir -p /data /opt/scripts /tmp/hadoop-logs \
    && chown -R hadoop:hadoop /data /opt/hadoop/etc/hadoop /tmp/hadoop-logs

# Prometheus JMX exporter (javaagent) — daemon bật bằng -javaagent trong *_OPTS (manifest K8s)
ARG JMX_EXPORTER_VERSION=1.0.1
RUN set -eux; mkdir -p /opt/jmx; \
    curl -fsSL -o /opt/jmx/jmx_prometheus_javaagent.jar \
      "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar"
COPY jmx-hadoop.yaml /opt/jmx/hadoop.yaml

COPY --chmod=0755 k8s-topology.sh /opt/scripts/k8s-topology.sh
COPY --chmod=0755 load-config.sh /opt/scripts/load-config.sh

USER 1000
WORKDIR /opt/hadoop
