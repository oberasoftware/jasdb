FROM eclipse-temurin:25.0.5.1_2-jdk-noble AS unpack
WORKDIR /distribution
COPY jasdb_assembly/target/jasdb_*.zip /tmp/jasdb.zip
RUN jar xf /tmp/jasdb.zip \
    && mv jasdb_* /jasdb \
    && test -f /jasdb/lib/jasdb-service.jar \
    && test -f /jasdb/configuration/jasdb.xml \
    && chmod +x /jasdb/*.sh

FROM eclipse-temurin:25.0.5.1_2-jre-noble
LABEL org.opencontainers.image.authors="Renze de Vries"
ENV JASDB_HOME=/jasdb-data
RUN groupadd --gid 10001 jasdb \
    && useradd --uid 10001 --gid jasdb --no-create-home --home-dir /jasdb-data jasdb \
    && install -d -o jasdb -g jasdb /jasdb-data
WORKDIR /jasdb
COPY --from=unpack /jasdb/ ./
USER 10001:10001
VOLUME ["/jasdb-data"]
EXPOSE 7050
CMD ["java", "-Xmx1024m", "-cp", "/jasdb/configuration/:/jasdb/lib/*", "com.oberasoftware.jasdb.service.JasDBMain"]
