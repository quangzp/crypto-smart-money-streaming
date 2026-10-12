# Hive Metastore 3.1.3 (catalog cho Spark: bảng bucketed, partition pruning, ANALYZE → CBO).
# Chọn 3.1.3 thay vì 4.x: Spark 3.5 dùng Hive client 2.3.9, HMS 4.x đã bỏ một số Thrift API cũ
# (vd get_table) → Spark 3.5 gọi HMS 4 lỗi "Invalid method name". HMS 3.1.3 tương thích ngược.
ARG HADOOP_IMAGE=smart-money/hadoop:3.3.6-1
FROM ${HADOOP_IMAGE}

ARG HIVE_VERSION=3.1.3
ARG HIVE_SHA256=0c9b6a6359a7341b6029cc9347435ee7b379f93846f779d710b13f795b54bb16
ARG PG_JDBC_VERSION=42.7.4

ENV HIVE_HOME=/opt/hive \
    PATH=/opt/hive/bin:$PATH

USER root
# Tarball từ build context "apache" (xem infra/images/hadoop/Dockerfile — lý do IPv4/IPv6).
RUN --mount=type=bind,from=apache,source=apache-hive-${HIVE_VERSION}-bin.tar.gz,target=/tmp/hive.tgz \
    set -eux; \
    echo "${HIVE_SHA256}  /tmp/hive.tgz" | sha256sum -c -; \
    tar -xzf /tmp/hive.tgz -C /opt; \
    mv "/opt/apache-hive-${HIVE_VERSION}-bin" /opt/hive; \
    rm -rf /opt/hive/examples /opt/hive/hcatalog /opt/hive/jdbc; \
    # Hive 3.1.3 kèm guava-19 xung đột Hadoop 3.3.x (NoSuchMethodError Preconditions.checkArgument)
    rm -f /opt/hive/lib/guava-*.jar; \
    cp /opt/hadoop/share/hadoop/common/lib/guava-*.jar /opt/hive/lib/; \
    # Trùng SLF4J binding với Hadoop (chỉ gây cảnh báo, bỏ cho log sạch)
    rm -f /opt/hive/lib/log4j-slf4j-impl-*.jar; \
    curl -fsSL -o "/opt/hive/lib/postgresql-${PG_JDBC_VERSION}.jar" \
      "https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar"; \
    chown -R hadoop:hadoop /opt/hive/conf

COPY --chmod=0755 hms-entrypoint.sh /opt/scripts/hms-entrypoint.sh

USER 1000
WORKDIR /opt/hive
ENTRYPOINT ["/opt/scripts/hms-entrypoint.sh"]
CMD ["metastore"]
