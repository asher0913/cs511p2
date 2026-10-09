####################################################################################
# DO NOT MODIFY THE BELOW ##########################################################

FROM eclipse-temurin:8-jdk-jammy

RUN apt update && \
    apt upgrade --yes && \
    apt install ssh openssh-server python3 --yes

COPY resources/configure-heartbeats.py /configure-heartbeats.py

# Setup common SSH key.
RUN ssh-keygen -t rsa -P '' -f ~/.ssh/shared_rsa -C common && \
    cat ~/.ssh/shared_rsa.pub >> ~/.ssh/authorized_keys && \
    chmod 0600 ~/.ssh/authorized_keys

# DO NOT MODIFY THE ABOVE ##########################################################
####################################################################################

# Setup HDFS/Spark resources here
# (the PySpark skeletons of Parts 1-4 also need python3 on every node; Spark 3.4.1
#  supports Python 3.7-3.11, so do not install a newer interpreter)

####################################################################################
# CS 511 Project 2: Hadoop 3.3.6 + Spark 3.4.1 base image (from Project 1) ##########################
#
# Everything that is expensive (downloading and unpacking ~1 GB of tarballs) lives
# in this image, which cs511p2-main and cs511p2-worker both build on. Each step is
# its own layer so that editing the setup or start scripts never re-downloads
# anything: Docker reuses the cached layers below.

# Ubuntu jammy ships Python 3.10, which Spark 3.4.1 supports; the base image
# above already installed it, so only the download tooling is added here.
RUN apt-get update && \
    apt-get install --yes --no-install-recommends curl ca-certificates procps && \
    rm -rf /var/lib/apt/lists/*

ENV HADOOP_VERSION=3.3.6 \
    SPARK_VERSION=3.4.1 \
    JAVA_HOME=/opt/java/openjdk \
    HADOOP_HOME=/opt/hadoop \
    SPARK_HOME=/opt/spark \
    LANG=C.UTF-8

ENV HADOOP_CONF_DIR=${HADOOP_HOME}/etc/hadoop \
    SPARK_CONF_DIR=${SPARK_HOME}/conf \
    HDFS_NAMENODE_USER=root \
    HDFS_DATANODE_USER=root \
    HDFS_SECONDARYNAMENODE_USER=root \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3

# `hdfs`, `hadoop`, `spark-submit` and `spark-shell` must be on PATH in the main
# Bash (Part 0); `docker compose exec` inherits this ENV.
ENV PATH=${HADOOP_HOME}/bin:${HADOOP_HOME}/sbin:${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}

# Hadoop 3.3.6. The architecture-independent tarball is used on purpose: it runs
# on both x86_64 and arm64 hosts, falling back to the pure-Java implementations
# of the native codecs.
RUN curl -fsSL --retry 5 --retry-delay 5 \
        -o /tmp/hadoop.tar.gz \
        "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" && \
    mkdir -p "${HADOOP_HOME}" && \
    tar -xzf /tmp/hadoop.tar.gz -C "${HADOOP_HOME}" --strip-components=1 && \
    rm -f /tmp/hadoop.tar.gz && \
    rm -rf "${HADOOP_HOME}/share/doc"

# Spark 3.4.1, prebuilt against Hadoop 3. Its bundled Hadoop client jars talk to
# the 3.3.6 NameNode above, so SPARK_DIST_CLASSPATH must stay unset.
RUN curl -fsSL --retry 5 --retry-delay 5 \
        -o /tmp/spark.tgz \
        "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop3.tgz" && \
    mkdir -p "${SPARK_HOME}" && \
    tar -xzf /tmp/spark.tgz -C "${SPARK_HOME}" --strip-components=1 && \
    rm -f /tmp/spark.tgz

# Shared configuration writer, run by setup-main.sh and setup-worker.sh.
COPY cs511p2-configure.sh /cs511p2-configure.sh

RUN hdfs version && spark-submit --version
