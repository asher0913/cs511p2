#!/bin/bash

####################################################################################
# DO NOT MODIFY THE BELOW ##########################################################

/etc/init.d/ssh start
eval "$(ssh-agent -s)"
ssh-add ~/.ssh/shared_rsa

# Apply the supplied timing before the student service-start commands below.
# No Hadoop installation is expected in the unfinished Part 0 starter.
if command -v hdfs >/dev/null 2>&1; then
    python3 /configure-heartbeats.py || exit 1
fi

# DO NOT MODIFY THE ABOVE ##########################################################
####################################################################################

# Start HDFS/Spark worker here

####################################################################################
# CS 511 Project 2 #################################################################
#
# worker1 and worker2 host two daemons each:
#   HDFS  DataNode      -> registers with the NameNode on main
#   Spark Worker        -> registers with the Spark Master on main
#
# This script runs again whenever the container is restarted, which is how a
# stopped worker rejoins the cluster.

set -euo pipefail

SPARK_MASTER_URL="spark://main:7077"

# The DataNode retries the NameNode by itself, so it can start right away.
echo "cs511p2: starting the HDFS DataNode on $(hostname)"
hdfs --daemon start datanode

# The Spark Worker only retries a bounded number of times, so wait for the
# master's port instead of spending those attempts.
echo -n "cs511p2: waiting for ${SPARK_MASTER_URL} "
ready=false
for _ in $(seq 1 120); do
    if (exec 3<>/dev/tcp/main/7077) 2>/dev/null; then
        exec 3<&- 3>&-
        echo " up"
        ready=true
        break
    fi
    echo -n "."
    sleep 2
done
[ "$ready" = true ] || { echo 'Spark master readiness timed out' >&2; exit 1; }

echo "cs511p2: starting the Spark Worker on $(hostname)"
"${SPARK_HOME}/sbin/start-worker.sh" "${SPARK_MASTER_URL}"

echo "cs511p2: $(hostname) is up"

bash
