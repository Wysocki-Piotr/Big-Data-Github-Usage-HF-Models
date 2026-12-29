# syntax=docker/dockerfile:1
# Official Hive image plus the PostgreSQL driver for the metastore
ARG HIVE_VERSION
FROM apache/hive:${HIVE_VERSION}
ARG POSTGRES_JDBC_VERSION
# The old driver from the base image would be loaded first and cannot log in to PostgreSQL 14 or newer
USER root
RUN rm /opt/hive/lib/postgresql-9.4.*.jar
USER hive
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar /opt/hive/lib/postgresql-jdbc.jar
