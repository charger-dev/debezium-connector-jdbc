# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM maven:3.9.8-eclipse-temurin-21 AS builder

WORKDIR /build/core
COPY --from=debezium-core . .
RUN --mount=type=cache,target=/root/.m2/repository,sharing=locked \
    mvn -B -ntp -nsu clean install \
    -pl :debezium-bom,:debezium-core,:debezium-testing-testcontainers,:debezium-ide-configs,:debezium-checkstyle,:debezium-assembly-descriptors,:debezium-revapi \
    -am \
    -Dquick \
    -Dmaven.test.skip=true \
    -DskipITs \
    -Dformat.formatter.goal=validate \
    -Dformat.imports.goal=check \
    -Dhttp.keepAlive=false \
    -Dmaven.wagon.http.pool=false \
    -Dmaven.wagon.httpconnectionManager.ttlSeconds=120

WORKDIR /build/jdbc
COPY . .
RUN --mount=type=cache,target=/root/.m2/repository,sharing=locked \
    mvn -B -ntp -nsu clean package -Dmaven.test.skip=true -DskipITs -Passembly

FROM confluentinc/cp-kafka-connect:7.9.0

ENV CONNECT_LOG4J_LOGGERS=org.reflections=ERROR

COPY --from=builder /build/jdbc/target/debezium-connector-jdbc-*-plugin.tar.gz /tmp/
RUN mkdir -p /usr/share/confluent-hub-components/debezium-connector-jdbc && \
    tar -xzf /tmp/debezium-connector-jdbc-*-plugin.tar.gz -C /usr/share/confluent-hub-components/
RUN echo "✅ Installed Debezium connector JARs:" && find /usr/share/confluent-hub-components/debezium-connector-jdbc -name '*.jar'
USER appuser


#FROM confluentinc/cp-kafka-connect:7.9.0
#
##ENV CONNECT_LOG4J_LOGGERS=io.debezium=DEBUG,org.hibernate.SQL=DEBUG
##ENV LOG4J_LOGGERS=io.debezium=DEBUG,org.hibernate.SQL=DEBUG
#
#COPY ./target/debezium-connector-jdbc-*-plugin.tar.gz /tmp/
#
#RUN mkdir -p /usr/share/confluent-hub-components/debezium-connector-jdbc && \
#    tar -xzf /tmp/debezium-connector-jdbc-*-plugin.tar.gz -C /usr/share/confluent-hub-components/debezium-connector-jdbc --strip-components=1
#
## Optional: Show what was installed
#RUN echo "✅ Installed Debezium connector JARs:" && find /usr/share/confluent-hub-components/debezium-connector-jdbc -name '*.jar'
#
#USER appuser
