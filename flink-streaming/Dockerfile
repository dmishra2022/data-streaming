# Stage 1 - build the fat JAR
FROM maven:3.9-eclipse-temurin-11 AS build
WORKDIR /app

COPY pom.xml ./
RUN mvn -B -q dependency:go-offline

COPY src ./src
RUN mvn -B -q clean package -DskipTests

# Stage 2 - lightweight Flink runtime that submits the job to the cluster
FROM flink:1.20.0-java11

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends netcat-openbsd && \
    rm -rf /var/lib/apt/lists/*

COPY --from=build /app/target/fraud-detector-1.0.jar /opt/flink/usrlib/fraud-detector.jar

ENV FLINK_JOBMANAGER_HOST=flink-jobmanager \
    FLINK_JOBMANAGER_PORT=8081 \
    KAFKA_BOOTSTRAP_SERVERS=kafka:9092

COPY submit-job.sh /opt/submit-job.sh
RUN chmod +x /opt/submit-job.sh

CMD ["/opt/submit-job.sh"]
