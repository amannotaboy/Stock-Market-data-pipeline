FROM apache/spark:3.5.7
USER root
RUN mkdir -p /opt/spark/app && \
    curl -fL --retry 4 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.9.2/iceberg-spark-runtime-3.5_2.12-1.9.2.jar -o /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.9.2.jar && \
    curl -fL --retry 4 https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/spark/jars/hadoop-aws-3.3.4.jar && \
    curl -fL --retry 4 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-s3/1.12.262/aws-java-sdk-s3-1.12.262.jar -o /opt/spark/jars/aws-java-sdk-s3-1.12.262.jar && \
    curl -fL --retry 4 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-core/1.12.262/aws-java-sdk-core-1.12.262.jar -o /opt/spark/jars/aws-java-sdk-core-1.12.262.jar && \
    curl -fL --retry 4 https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-dynamodb/1.12.262/aws-java-sdk-dynamodb-1.12.262.jar -o /opt/spark/jars/aws-java-sdk-dynamodb-1.12.262.jar && \
    curl -fL --retry 4 https://repo.maven.apache.org/maven2/com/amazonaws/jmespath-java/1.12.262/jmespath-java-1.12.262.jar -o /opt/spark/jars/jmespath-java-1.12.262.jar
COPY src/main/scala/vn/stockmarket/OhlcvLakehouse.scala /tmp/OhlcvLakehouse.scala
RUN mkdir -p /tmp/classes && \
    java -Dscala.usejavacp=true -cp '/opt/spark/jars/*' scala.tools.nsc.Main \
      -classpath '/opt/spark/jars/*' -d /tmp/classes /tmp/OhlcvLakehouse.scala && \
    python3 -c "import pathlib,zipfile; root=pathlib.Path('/tmp/classes'); z=zipfile.ZipFile('/opt/spark/app/stock-lakehouse.jar','w',zipfile.ZIP_DEFLATED); [z.write(p,p.relative_to(root)) for p in root.rglob('*') if p.is_file()]; z.close()" && \
    rm -rf /tmp/classes /tmp/OhlcvLakehouse.scala
USER spark
