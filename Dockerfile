FROM eclipse-temurin:25.0.2_10-jre-noble

RUN apt-get update \
    && apt-get install -y --no-install-recommends unzip \
    && rm -rf /var/lib/apt/lists/*

COPY jasdb_assembly/target/*.zip /
RUN unzip jasdb*.zip
RUN rm *.zip
RUN mv jasdb* /jasdb
RUN chmod +x /jasdb/*.sh

ENV JASDB_HOME=/jasdb-data
ENV JAVA_HOME=/opt/java/openjdk

WORKDIR /jasdb
CMD ["/opt/java/openjdk/bin/java", \
    "-Dcom.sun.management.jmxremote.port=9999", \
    "-Dcom.sun.management.jmxremote.ssl=false", \
    "-Dcom.sun.management.jmxremote.authenticate=false", \
    "-Xmx1024m", \
    "-cp", \
    "/jasdb/lib/*:/jasdb/configuration/", \
    "com.oberasoftware.jasdb.service.JasDBMain"]

VOLUME /jasdb-data

EXPOSE 7050
LABEL org.opencontainers.image.authors="Renze de Vries"
