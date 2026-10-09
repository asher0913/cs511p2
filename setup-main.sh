#!/bin/bash
export JAVA_HOME=/opt/java/openjdk

####################################################################################
# DO NOT MODIFY THE BELOW ##########################################################

ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa
cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
chmod 0600 ~/.ssh/authorized_keys

# DO NOT MODIFY THE ABOVE ##########################################################
####################################################################################

# Setup HDFS/Spark main here

####################################################################################
# CS 511 Project 2 #################################################################
#
# Hadoop 3.3.6 and Spark 3.4.1 are already unpacked into /opt by
# cs511p2-common.Dockerfile, so this build step only writes configuration. main
# and the workers share one configuration file; the roles differ only in which
# daemons start-main.sh and start-worker.sh launch.
#
# main runs: NameNode + DataNode (HDFS), Spark Master + Spark Worker, and the
# search API of Part 2 with its SQLite database under /data.

set -e

bash /cs511p2-configure.sh

# Keep SSH from stalling on host-key prompts when main reaches the workers.
cat >> /root/.ssh/config <<'SSH_EOF'
Host *
    StrictHostKeyChecking no
    UserKnownHostsFile /dev/null
    LogLevel ERROR
SSH_EOF
chmod 0600 /root/.ssh/config

# search/serve.sh writes the database here (server.py's --database default).
mkdir -p /data

echo "cs511p2: main image ready"
