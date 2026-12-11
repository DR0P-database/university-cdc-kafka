FROM maven:3.9-eclipse-temurin-11 AS handler-builder

WORKDIR /build
COPY mongodb-cdc-handler/pom.xml ./
COPY mongodb-cdc-handler/src ./src
RUN mvn -B -q -DskipTests package

FROM confluentinc/cp-kafka-connect:7.8.0

ARG DEBEZIUM_VERSION=2.5.4.Final
ARG REDIS_CONNECT_VERSION=1.2.0

USER root

# 1. Debezium PostgreSQL Source Connector (Maven Central)
RUN mkdir -p /usr/share/confluent-hub-components/debezium-connector-postgres \
    && curl -fsSL "https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz" \
       | tar -xz -C /usr/share/confluent-hub-components/debezium-connector-postgres --strip-components=1

# 2. Official Confluent Elasticsearch Sink Connector (ES 8.x) + StructKeyToString SMT
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-elasticsearch:latest
COPY --from=handler-builder /build/target/university-mongo-cdc-handler-1.0.0.jar \
    /usr/share/confluent-hub-components/confluentinc-kafka-connect-elasticsearch/lib/university-mongo-cdc-handler-1.0.0.jar

# 3. Official Redis Kafka Connect Sink (v1.2.0 local zip install; requires Java 17 -> cp-kafka-connect:7.8.0)
RUN curl -fsSL -o /tmp/redis-redis-kafka-connect-${REDIS_CONNECT_VERSION}.zip \
      "https://github.com/redis-field-engineering/redis-kafka-connect/releases/download/v${REDIS_CONNECT_VERSION}/redis-redis-kafka-connect-${REDIS_CONNECT_VERSION}.zip" \
    && confluent-hub install --no-prompt /tmp/redis-redis-kafka-connect-${REDIS_CONNECT_VERSION}.zip \
    && rm -f /tmp/redis-redis-kafka-connect-${REDIS_CONNECT_VERSION}.zip

# 4. Official Neo4j 5 Kafka Sink Connector (Java 17)
RUN confluent-hub install --no-prompt neo4j/kafka-connect-neo4j:latest

# 5. Official MongoDB Kafka Sink Connector 1.16.0 (PostgresHandler + custom UniversityHierarchyCdcHandler)
RUN confluent-hub install --no-prompt mongodb/kafka-connect-mongodb:1.16.0
COPY --from=handler-builder /build/target/university-mongo-cdc-handler-1.0.0.jar \
    /usr/share/confluent-hub-components/mongodb-kafka-connect-mongodb/lib/university-mongo-cdc-handler-1.0.0.jar

RUN chown -R appuser:appuser /usr/share/confluent-hub-components
USER appuser
