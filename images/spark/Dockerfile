# Spark image for the nightly pipeline: stock Apache Spark + S3A support + job code.
# Build from the repository root:  make build-images
#
# The S3A jars must match the Hadoop version bundled with Spark. Spark 4.2.1
# ships hadoop-client 3.5.0, and hadoop-aws 3.5.0 is built against AWS SDK v2
# bundle 2.35.4 and analyticsaccelerator-s3 1.3.1 (see its pom on Maven Central).
ARG SPARK_BASE=apache/spark:4.2.1-scala2.13-java21-python3-ubuntu
FROM ${SPARK_BASE}

ARG SPARK_VERSION=4.2.1
ARG SCALA_BINARY=2.13
ARG HADOOP_VERSION=3.5.0
ARG AWS_SDK_VERSION=2.35.4
ARG ANALYTICS_ACCELERATOR_VERSION=1.3.1
ARG MAVEN=https://repo1.maven.org/maven2

USER root

# hadoop-aws: the s3a:// file system.  bundle: the AWS SDK it calls.
# spark-hadoop-cloud: lets Spark use the S3A "magic" committer, which writes
# part files straight to their final place without renames.
ADD --chmod=644 ${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/software/amazon/awssdk/bundle/${AWS_SDK_VERSION}/bundle-${AWS_SDK_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/${ANALYTICS_ACCELERATOR_VERSION}/analyticsaccelerator-s3-${ANALYTICS_ACCELERATOR_VERSION}.jar /opt/spark/jars/
ADD --chmod=644 ${MAVEN}/org/apache/spark/spark-hadoop-cloud_${SCALA_BINARY}/${SPARK_VERSION}/spark-hadoop-cloud_${SCALA_BINARY}-${SPARK_VERSION}.jar /opt/spark/jars/

# Only the data generator needs these; the Spark job uses PySpark from the base image.
RUN python3 -m pip install --no-cache-dir numpy==2.2.6 boto3==1.43.0

COPY spark-jobs/generate_data.py spark-jobs/transactions_job.py /opt/spark/app/

USER 185
