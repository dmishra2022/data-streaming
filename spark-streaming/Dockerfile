FROM apache/spark:3.4.0

USER root

COPY requirements.txt /tmp/
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt && \
    mkdir -p /tmp/.ivy2 /tmp/checkpoints && \
    chmod -R 777 /tmp/.ivy2 /tmp/checkpoints

# Copy application
COPY fraud_detector.py /opt/spark-apps/

WORKDIR /opt/spark-apps

USER 1001

CMD ["spark-submit", \
     "--master", "spark://spark-master:7077", \
     "--deploy-mode", "client", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.apache.spark:spark-streaming-kafka-0-10_2.12:3.4.0", \
     "--conf", "spark.jars.ivy=/tmp/.ivy2", \
     "--conf", "spark.sql.shuffle.partitions=4", \
     "--conf", "spark.streaming.stopGracefullyOnShutdown=true", \
     "fraud_detector.py"]