#!/bin/bash

####################################################################################
# DO NOT MODIFY THE BELOW ##########################################################

# Exchange SSH keys.
/etc/init.d/ssh start
eval "$(ssh-agent -s)"
ssh-add ~/.ssh/shared_rsa
for node in worker1 worker2; do
    ready=false
    for attempt in {1..60}; do
        if ssh-copy-id -i ~/.ssh/id_rsa.pub -o 'IdentityFile ~/.ssh/shared_rsa' \
                -o StrictHostKeyChecking=no -o ConnectTimeout=2 -f "$node"; then
            ready=true
            break
        fi
        sleep 1
    done
    if [ "$ready" = false ]; then
        echo "Could not exchange SSH keys with $node" >&2
        exit 1
    fi
done

# Apply the supplied timing before the student service-start commands below.
# No Hadoop installation is expected in the unfinished Part 0 starter.
if command -v hdfs >/dev/null 2>&1; then
    python3 /configure-heartbeats.py || exit 1
fi

# DO NOT MODIFY THE ABOVE ##########################################################
####################################################################################

# Start HDFS/Spark main here

####################################################################################
# CS 511 Project 2 #################################################################
#
# main hosts four daemons:
#   HDFS  NameNode (hdfs://main:9000) + DataNode
#   Spark Master (spark://main:7077)  + Worker
#
# Every node starts its own daemons from its own start script rather than having
# main drive start-dfs.sh / start-workers.sh over SSH. A DataNode and a Spark
# Worker both retry until their master answers, so no start-up ordering is
# needed, and a restarted worker container rejoins the cluster on its own.

set -euo pipefail

NAMENODE_DIR=/opt/hdfs/namenode
SPARK_MASTER_URL="spark://main:7077"
CHECKPOINT_DIR=/spark/checkpoints

# Format once. Re-formatting an existing NameNode would issue a new cluster ID
# and orphan every DataNode that already holds blocks.
if [ ! -d "${NAMENODE_DIR}/current" ]; then
    echo "cs511p2: formatting the NameNode in ${NAMENODE_DIR}"
    hdfs namenode -format -force -nonInteractive || exit 1
fi

echo "cs511p2: starting HDFS NameNode and DataNode on main"
hdfs --daemon start namenode
hdfs --daemon start datanode

# The NameNode accepts reads while in safe mode but refuses writes, so wait for
# it to come out before creating directories or starting Spark.
echo -n "cs511p2: waiting for the NameNode to leave safe mode "
ready=false
for _ in $(seq 1 60); do
    if hdfs dfsadmin -safemode get 2>/dev/null | grep -q 'Safe mode is OFF'; then
        echo " done"
        ready=true
        break
    fi
    echo -n "."
    sleep 2
done
[ "$ready" = true ] || { echo 'NameNode readiness timed out' >&2; exit 1; }

# PageRank checkpoints its ranks here every few iterations (Part 0, Part 1).
# mkdir -p is idempotent, so a restarted main keeps any existing checkpoints.
echo -n "cs511p2: creating hdfs://main:9000${CHECKPOINT_DIR} "
ready=false
for _ in $(seq 1 30); do
    if hdfs dfs -mkdir -p "${CHECKPOINT_DIR}" 2>/dev/null; then
        echo " done"
        ready=true
        break
    fi
    echo -n "."
    sleep 2
done
[ "$ready" = true ] || { echo 'Checkpoint directory creation timed out' >&2; exit 1; }

echo "cs511p2: starting Spark Master and Worker on main"
"${SPARK_HOME}/sbin/start-master.sh"
ready=false
for _ in $(seq 1 60); do
    if (exec 3<>/dev/tcp/main/7077) 2>/dev/null; then
        ready=true
        break
    fi
    sleep 1
done
[ "$ready" = true ] || { echo 'Spark master readiness timed out' >&2; exit 1; }
"${SPARK_HOME}/sbin/start-worker.sh" "${SPARK_MASTER_URL}"

echo "cs511p2: main is up"
hdfs dfsadmin -report 2>/dev/null | sed -n '1,12p'

bash
