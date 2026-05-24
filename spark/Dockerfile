FROM apache/spark:3.5.0
USER root

RUN pip install clickhouse-connect==0.6.7

# Create Ivy cache directory and set permissions
RUN mkdir -p /tmp/ivy-cache && chmod -R 777 /tmp/ivy-cache

COPY spark_consumer.py /opt/spark-apps/

USER 185

CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[2]", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", \
     "--repositories", "https://repo1.maven.org/maven2/", \
     "--conf", "spark.jars.ivy=/tmp/ivy-cache", \
     "/opt/spark-apps/spark_consumer.py"]
