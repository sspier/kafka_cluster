# All release downloads are SHA256 checked; original dependency versions retained.
ARG KAFKA_VERSION=4.3.1
ARG STRIMZI_VERSION=1.2.0
FROM python:3.13.7-slim-bookworm@sha256:adafcc17694d715c905b4c7bebd96907a1fd5cf183395f0ebc4d3428bd22d92d AS dependencies
COPY docker/scripts/assemble-plugin.py /assemble-plugin.py
RUN --mount=type=cache,target=/download-cache,sharing=locked python /assemble-plugin.py /inputs /download-cache

FROM eclipse-temurin:21.0.9_10-jdk@sha256:e8d57b6c5c73d93212a4384f588309b44bc75fd15b38f78e6a6db1b350dc4ef3 AS compile
COPY --from=dependencies /inputs /inputs
COPY tests/integration/java /src
RUN mkdir /classes && javac --release 21 -cp '/inputs/*:/inputs/plugin/*' -d /classes /src/*.java

# Preserve the Strimzi runtime and entrypoint; never run the official Apache
# entrypoint under Strimzi. Operator-managed startup creates writable /tmp paths.
FROM quay.io/strimzi/kafka:${STRIMZI_VERSION}-kafka-${KAFKA_VERSION}@sha256:e90a1a74af4226f3ca4d1ebef3ab13bdb09754ae17ca4c1444f7fcbb0ca8ea9a AS strimzi
USER root
COPY --from=dependencies /inputs/plugin /opt/kafka/plugins/tiered-storage
COPY --from=dependencies /inputs/plugin-inventory.json /opt/kafka/plugins/plugin-inventory.json
COPY --from=compile /classes /opt/kafka/verification
COPY docker/scripts/strimzi-start.sh /opt/kafka/strimzi-start.sh
RUN mv /opt/kafka/kafka_run.sh /opt/kafka/kafka_run.original.sh \
 && cp /opt/kafka/strimzi-start.sh /opt/kafka/kafka_run.sh \
 && chmod 755 /opt/kafka/kafka_run.sh \
 && java -cp '/opt/kafka/libs/*:/opt/kafka/verification' PluginCheck /opt/kafka/plugins/tiered-storage configure
USER 1001

FROM apache/kafka:${KAFKA_VERSION}@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837 AS local
USER root
COPY --from=dependencies /inputs/plugin /opt/kafka/plugins/tiered-storage
COPY --from=dependencies /inputs/plugin-inventory.json /opt/kafka/plugins/plugin-inventory.json
COPY --from=dependencies /inputs/jmx_prometheus_javaagent-1.6.0.jar /opt/kafka/metrics/jmx-exporter.jar
COPY --from=compile /classes /opt/kafka/verification
COPY config/broker.properties /opt/kafka/shared/broker.properties
COPY docker/kafka/metrics.yaml /opt/kafka/metrics/config.yaml
COPY docker/scripts/start-kafka.sh /opt/kafka/start-kafka.sh
RUN chmod 755 /opt/kafka/start-kafka.sh && chown -R appuser:appuser /opt/kafka/verification /opt/kafka/plugins /opt/kafka/metrics \
 && java -cp '/opt/kafka/libs/*:/opt/kafka/verification' PluginCheck /opt/kafka/plugins/tiered-storage configure
USER appuser
ENTRYPOINT ["/opt/kafka/start-kafka.sh"]
