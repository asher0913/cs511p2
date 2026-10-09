#!/bin/bash
export JAVA_HOME=/opt/java/openjdk

####################################################################################
# DO NOT MODIFY THE BELOW ##########################################################

ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa
cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys
chmod 0600 ~/.ssh/authorized_keys

# DO NOT MODIFY THE ABOVE ##########################################################
####################################################################################

# Setup HDFS/Spark worker here

####################################################################################
# CS 511 Project 2 #################################################################
#
# The workers get exactly the same Hadoop and Spark configuration as main (see
# cs511p2-configure.sh); only the set of daemons differs.
#
# worker1 and worker2 run: DataNode (HDFS) and Spark Worker.

set -e

bash /cs511p2-configure.sh

cat >> /root/.ssh/config <<'SSH_EOF'
Host *
    StrictHostKeyChecking no
    UserKnownHostsFile /dev/null
    LogLevel ERROR
SSH_EOF
chmod 0600 /root/.ssh/config

echo "cs511p2: worker image ready"
