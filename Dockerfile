FROM big-data-capstone/stock-spark-iceberg:0.2.0 AS lake
FROM eclipse-temurin:17-jre AS jre
FROM apache/airflow:2.10.5-python3.11

COPY --from=jre /opt/java/openjdk /opt/java/openjdk
COPY --from=lake /opt/spark /opt/spark
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark SPARK_CONNECTORS_BUNDLED=1
USER airflow
RUN test -f /opt/spark/python/lib/pyspark.zip || pip install --no-cache-dir pyspark==3.5.7
RUN pip install --no-cache-dir "psycopg2-binary==2.9.10" "kubernetes==31.0.0" "apache-airflow==2.10.5" "boto3" "pyarrow==17.0.0"
