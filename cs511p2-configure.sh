#!/bin/bash
# Shared HDFS/Spark configuration for every node of the cs511p2 cluster.
#
# setup-main.sh and setup-worker.sh both run this file at image build time so
# that main, worker1 and worker2 end up with byte-identical configuration. The
# only per-role difference is which daemons start-main.sh / start-worker.sh
# launch, so nothing here needs to branch on the role.
#
# Layout produced here:
#   /opt/hadoop            Hadoop 3.3.6 (unpacked in cs511p2-common.Dockerfile)
#   /opt/spark             Spark 3.4.1  (unpacked in cs511p2-common.Dockerfile)
#   /opt/hdfs/namenode     dfs.namenode.name.dir (only used on main)
#   /opt/hdfs/datanode     dfs.datanode.data.dir (used on all three nodes)

set -euo pipefail

JAVA_HOME="${JAVA_HOME:-/opt/java/openjdk}"
HADOOP_HOME="${HADOOP_HOME:-/opt/hadoop}"
SPARK_HOME="${SPARK_HOME:-/opt/spark}"
HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-${HADOOP_HOME}/etc/hadoop}"
SPARK_CONF_DIR="${SPARK_CONF_DIR:-${SPARK_HOME}/conf}"

HDFS_DATA_ROOT=/opt/hdfs
NAMENODE_DIR="${HDFS_DATA_ROOT}/namenode"
DATANODE_DIR="${HDFS_DATA_ROOT}/datanode"

NAMENODE_HOST=main
NAMENODE_PORT=9000
SPARK_MASTER_URL="spark://${NAMENODE_HOST}:7077"

echo "cs511p2: configuring Hadoop in ${HADOOP_HOME} and Spark in ${SPARK_HOME}"

mkdir -p "${NAMENODE_DIR}" "${DATANODE_DIR}" "${HDFS_DATA_ROOT}/tmp" \
         "${HADOOP_HOME}/logs" "${HADOOP_HOME}/pids" \
         "${SPARK_HOME}/logs" "${SPARK_HOME}/pids" "${SPARK_HOME}/work"

####################################################################################
# Hadoop: core-site.xml ############################################################
# fs.defaultFS is what makes bare paths such as `hdfs dfs -ls /` and Spark's
# `hdfs://main:9000/...` URIs resolve to the NameNode on main.

cat > "${HADOOP_CONF_DIR}/core-site.xml" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://${NAMENODE_HOST}:${NAMENODE_PORT}</value>
    </property>
    <property>
        <name>hadoop.tmp.dir</name>
        <value>${HDFS_DATA_ROOT}/tmp</value>
    </property>
    <property>
        <name>io.file.buffer.size</name>
        <value>131072</value>
    </property>
    <property>
        <name>fs.trash.interval</name>
        <value>0</value>
    </property>
</configuration>
EOF

####################################################################################
# Hadoop: hdfs-site.xml ############################################################
# Three DataNodes hold three replicas of every block, so the cluster keeps
# serving reads while one worker is down (Part 1 Q3).
#
# The *-bind-host entries make the NameNode listen on every interface instead of
# only the address its hostname resolves to, and use-datanode-hostname makes
# clients reach DataNodes through Docker DNS names rather than container IPs,
# which change when a container is restarted.
#
# The two heartbeat properties are rewritten by the supplied
# /configure-heartbeats.py before the daemons start; they are repeated here so
# that the configuration is complete and valid on its own.

cat > "${HADOOP_CONF_DIR}/hdfs-site.xml" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>
<configuration>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file://${NAMENODE_DIR}</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file://${DATANODE_DIR}</value>
    </property>
    <property>
        <name>dfs.replication</name>
        <value>3</value>
    </property>
    <property>
        <name>dfs.namenode.rpc-bind-host</name>
        <value>0.0.0.0</value>
    </property>
    <property>
        <name>dfs.namenode.servicerpc-bind-host</name>
        <value>0.0.0.0</value>
    </property>
    <property>
        <name>dfs.namenode.http-bind-host</name>
        <value>0.0.0.0</value>
    </property>
    <property>
        <name>dfs.datanode.use.datanode.hostname</name>
        <value>true</value>
    </property>
    <property>
        <name>dfs.client.use.datanode.hostname</name>
        <value>true</value>
    </property>
    <property>
        <name>dfs.permissions.enabled</name>
        <value>false</value>
    </property>
    <property>
        <name>dfs.namenode.safemode.extension</name>
        <value>0</value>
    </property>
    <property>
        <name>dfs.heartbeat.interval</name>
        <value>1</value>
    </property>
    <property>
        <name>dfs.namenode.heartbeat.recheck-interval</name>
        <value>1000</value>
    </property>
</configuration>
EOF

####################################################################################
# Hadoop: hadoop-env.sh and workers ################################################
# A Hadoop daemon does not inherit the Dockerfile ENV when it is launched over
# SSH, so JAVA_HOME and the directory layout are pinned in hadoop-env.sh, which
# every Hadoop entry point sources.

cat >> "${HADOOP_CONF_DIR}/hadoop-env.sh" <<EOF

####################################################################################
# CS 511 Project 1 #################################################################
export JAVA_HOME=${JAVA_HOME}
export HADOOP_HOME=${HADOOP_HOME}
export HADOOP_CONF_DIR=${HADOOP_CONF_DIR}
export HADOOP_LOG_DIR=${HADOOP_HOME}/logs
export HADOOP_PID_DIR=${HADOOP_HOME}/pids
export HDFS_NAMENODE_USER=root
export HDFS_DATANODE_USER=root
export HDFS_SECONDARYNAMENODE_USER=root
export HADOOP_SSH_OPTS="-o StrictHostKeyChecking=no -o ConnectTimeout=5"
# Without a cap each daemon may grow to a quarter of the machine's memory. The
# NameNode tracks only a few thousand blocks here, so 512 MB is plenty, and the
# cap keeps three containers' worth of daemons inside Docker's 8 GB.
export HADOOP_HEAPSIZE_MAX=512m
EOF

printf '%s\n' main worker1 worker2 > "${HADOOP_CONF_DIR}/workers"

####################################################################################
# Spark: spark-env.sh ##############################################################
# HADOOP_CONF_DIR lets Spark resolve hdfs:// URIs through the same NameNode.
# The worker resources are pinned rather than auto-detected: a container reports
# the whole host's CPUs and memory, so three auto-sized workers on one machine
# would each claim resources the machine does not have three times over.
#
# spark.executor.cores is deliberately left unset, which is what makes the
# standalone master place exactly one executor per worker: three executors, on
# main, worker1 and worker2 (Part 0).
#
# Each worker offers 2 cores, so the cluster runs six tasks at once. Project 1
# ran one core per worker because its Pi benchmark drew points from one
# java.util.Random shared by concurrent task threads, which biased the estimate;
# Project 2 has no random sampling, so the second core simply halves the time
# of every PageRank iteration.
#
# Memory is budgeted for Docker's 8 GB: a 1 GB executor per node, a 1 GB driver
# on main, and 512 MB for each HDFS and Spark daemon.

cat > "${SPARK_CONF_DIR}/spark-env.sh" <<EOF
#!/usr/bin/env bash
# CS 511 Project 1
export JAVA_HOME=${JAVA_HOME}
export HADOOP_HOME=${HADOOP_HOME}
export HADOOP_CONF_DIR=${HADOOP_CONF_DIR}
export SPARK_HOME=${SPARK_HOME}
export SPARK_CONF_DIR=${SPARK_CONF_DIR}

export SPARK_MASTER_HOST=${NAMENODE_HOST}
export SPARK_MASTER_PORT=7077
export SPARK_MASTER_WEBUI_PORT=8080
export SPARK_WORKER_WEBUI_PORT=8081

export SPARK_WORKER_CORES=2
export SPARK_WORKER_MEMORY=2g
export SPARK_WORKER_DIR=${SPARK_HOME}/work
export SPARK_LOCAL_DIRS=${SPARK_HOME}/work/local
export SPARK_LOG_DIR=${SPARK_HOME}/logs
export SPARK_PID_DIR=${SPARK_HOME}/pids
export SPARK_DAEMON_MEMORY=512m

export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3
EOF
chmod +x "${SPARK_CONF_DIR}/spark-env.sh"

####################################################################################
# Spark: spark-defaults.conf #######################################################

cat > "${SPARK_CONF_DIR}/spark-defaults.conf" <<EOF
# CS 511 Project 1
spark.master                     ${SPARK_MASTER_URL}
spark.driver.memory              1g
spark.executor.memory            1g
spark.default.parallelism        6
spark.sql.shuffle.partitions     6
spark.ui.showConsoleProgress     false
spark.eventLog.enabled           false
spark.hadoop.fs.defaultFS        hdfs://${NAMENODE_HOST}:${NAMENODE_PORT}
EOF

printf '%s\n' main worker1 worker2 > "${SPARK_CONF_DIR}/workers"

####################################################################################
# Login-shell environment ##########################################################
# `docker compose exec` inherits the image ENV, but an SSH session does not, so
# the same variables are exported from /etc/profile.d and from the top of
# ~/.bashrc (Ubuntu's ~/.bashrc returns early for non-interactive shells, which
# is exactly the kind of shell `ssh worker1 <command>` starts).

cat > /etc/profile.d/cs511p2.sh <<EOF
export JAVA_HOME=${JAVA_HOME}
export HADOOP_HOME=${HADOOP_HOME}
export HADOOP_CONF_DIR=${HADOOP_CONF_DIR}
export SPARK_HOME=${SPARK_HOME}
export SPARK_CONF_DIR=${SPARK_CONF_DIR}
export PYSPARK_PYTHON=python3
export PYSPARK_DRIVER_PYTHON=python3
export PATH=\${HADOOP_HOME}/bin:\${HADOOP_HOME}/sbin:\${SPARK_HOME}/bin:\${SPARK_HOME}/sbin:\${PATH}
EOF
chmod +x /etc/profile.d/cs511p2.sh

touch /root/.bashrc
printf '%s\n' '. /etc/profile.d/cs511p2.sh' | cat - /root/.bashrc > /root/.bashrc.new
mv /root/.bashrc.new /root/.bashrc

echo "cs511p2: configuration written"
