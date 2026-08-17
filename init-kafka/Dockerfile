FROM apache/kafka:latest

USER root

# Copy initialization script
COPY init-topics.sh /app/

USER appuser
WORKDIR /app

CMD ["/bin/bash", "/app/init-topics.sh"]