# There is no official HBase image, so this one unpacks the official release
FROM eclipse-temurin:11-jre-jammy
ARG HBASE_VERSION
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends curl procps; \
    rm -rf /var/lib/apt/lists/*; \
    name="hbase-${HBASE_VERSION}-hadoop3-bin.tar.gz"; \
    url="https://archive.apache.org/dist/hbase/${HBASE_VERSION}/${name}"; \
    curl -fsSL "$url" -o "/tmp/${name}"; \
    sum="$(curl -fsSL "${url}.sha512" | tr -d ' \n' | cut -d: -f2 | tr 'A-F' 'a-f')"; \
    echo "${sum}  /tmp/${name}" | sha512sum -c -; \
    mkdir -p /opt/hbase; \
    tar -xzf "/tmp/${name}" -C /opt/hbase --strip-components=1; \
    rm -rf "/tmp/${name}" /opt/hbase/docs
ENV PATH="/opt/hbase/bin:${PATH}" HBASE_LOG_DIR=/tmp
ENTRYPOINT ["/opt/hbase/bin/hbase"]
