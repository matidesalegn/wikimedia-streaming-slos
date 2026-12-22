# Flink 2.2 with the Kafka SQL connector and the Confluent Schema Registry Avro format.
# Jars come from Maven Central and are pinned by SHA-256, so a changed artefact fails the build.
FROM flink:2.2.2-java21

ADD --chmod=644 \
    --checksum=sha256:f3db8802b23523d6dbc2142ac6c6a5fecdc99881b24d5e1db82256aa32568b6e \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.2/flink-sql-connector-kafka-5.1.0-2.2.jar \
    /opt/flink/lib/
ADD --chmod=644 \
    --checksum=sha256:c514ae34d34cc218d56b78c2a935e066a7c8dc2694f214d25affefd5648699da \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/2.2.2/flink-sql-avro-confluent-registry-2.2.2.jar \
    /opt/flink/lib/

# Checkpoints live on a shared volume; Docker seeds a new named volume with this owner.
USER root
RUN mkdir -p /flink-data && chown flink:flink /flink-data
USER flink

COPY --chmod=755 docker/flink/submit-job.sh /opt/flink/bin/submit-job.sh
COPY flink/sql /opt/flink/sql
