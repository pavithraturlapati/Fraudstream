# Flink 1.20 with the Kafka SQL connector on the classpath, plus a JobManager
# start script that submits the feature job automatically.
FROM flink:1.20.0-java17
RUN apt-get update \
 && apt-get install -y --no-install-recommends curl \
 && rm -rf /var/lib/apt/lists/*
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar /opt/flink/lib/
COPY --chmod=755 start-jobmanager.sh /opt/flink/fraud/start-jobmanager.sh
# Strip Windows line endings in case the script was checked out with CRLF.
RUN sed -i 's/\r$//' /opt/flink/fraud/start-jobmanager.sh
