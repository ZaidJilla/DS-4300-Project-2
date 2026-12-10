# Spark 3.5 + Iceberg + the AWS bundle, configured to talk to Floci exactly as
# it would talk to real AWS Glue and S3. Mirrors the image used in class
# (NU-DS4300/intro-DE-floci), minus the PostgreSQL driver this project does
# not need, plus shapely for the Step 5 point-in-polygon join.
FROM python:3.10-bookworm

# Spark needs only a headless JRE; the full JDK pulls in X11, Mesa and ALSA.
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        curl unzip openjdk-17-jre-headless && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# AWS CLI v2, so the lake can be inspected with the same commands that would
# run against a real AWS account.
RUN curl -fsSL "https://awscli.amazonaws.com/awscli-exe-linux-$(uname -m).zip" -o awscliv2.zip && \
    unzip -q awscliv2.zip && ./aws/install && rm -rf awscliv2.zip aws

COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

ENV SPARK_HOME=/usr/local/lib/python3.10/site-packages/pyspark
ENV SPARK_MAJOR_VERSION=3.5
ENV ICEBERG_VERSION=1.9.2

# Iceberg runtime for Spark.
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12-${ICEBERG_VERSION}.jar \
    -o ${SPARK_HOME}/jars/iceberg-spark-runtime-${SPARK_MAJOR_VERSION}_2.12-${ICEBERG_VERSION}.jar

# Iceberg AWS bundle: S3FileIO, the AWS SDK v2, and the SigV4 signer the Glue
# Iceberg REST endpoint requires.
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
    -o ${SPARK_HOME}/jars/iceberg-aws-bundle-${ICEBERG_VERSION}.jar

# hadoop-aws is the S3A connector Spark uses to read the raw Bronze files,
# which are plain Parquet and JSON rather than Iceberg tables. 3.3.4 matches
# the Hadoop client bundled with pyspark 3.5.2.
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    -o ${SPARK_HOME}/jars/hadoop-aws-3.3.4.jar && \
    curl -fsSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    -o ${SPARK_HOME}/jars/aws-java-sdk-bundle-1.12.262.jar

COPY spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf

WORKDIR /app