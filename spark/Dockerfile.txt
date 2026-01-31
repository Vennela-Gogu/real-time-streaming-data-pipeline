FROM apache/spark:3.4.1

USER root
WORKDIR /app

# Install ONLY required Python libs
RUN pip install kafka-python psycopg2-binary

COPY spark_streaming.py /app/

# Pass Kafka connector directly to spark-submit
CMD ["/opt/spark/bin/spark-submit", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1", \
     "--master", "local[*]", \
     "/app/spark_streaming.py"]
