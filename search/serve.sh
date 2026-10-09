#!/bin/bash
# CS 511 Project 2, Part 2: build the index and start the search API on main.
#
#   bash serve.sh <articles_uri> <ranks_uri>
#
# `make serve` and the tests copy this directory to /search on main and run
# this script there (so hdfs, spark-submit and python3 are at hand). It must
# (re)build everything from the given inputs, start the server in the
# background on port 8000, and return once GET /health answers. Run it twice
# and the second run must replace the first server.
set -e -o pipefail
cd "$(dirname "$0")"

ARTICLES_URI="$1"
RANKS_URI="$2"
INDEX_URI="hdfs://main:9000/search/index"
DATABASE=/data/search.db

# 0. Stop a server started earlier, and wait until it has released port 8000.
pkill -f '[s]erver.py' || true
for _ in $(seq 1 50); do
    pgrep -f '[s]erver.py' > /dev/null || break
    sleep 0.2
done
pkill -9 -f '[s]erver.py' || true

# 1. Build the index with Spark. Build and load are timed separately for the
#    report; both lines also end up in /search/timings.log.
hdfs dfs -rm -r -f "$INDEX_URI"
started=$(date +%s.%N)
spark-submit --master spark://main:7077 indexer.py "$ARTICLES_URI" "$RANKS_URI" "$INDEX_URI"
build_seconds=$(python3 -c "print('%.1f' % ($(date +%s.%N) - $started))")
echo "INDEX BUILD SECONDS: ${build_seconds}" | tee /search/timings.log

# 2. Load it into the database: SQLite, embedded in the server process, so
#    there is no database service to start. load.py streams the index out of
#    HDFS into a new file and renames it over the old one.
mkdir -p "$(dirname "$DATABASE")"
python3 load.py "$INDEX_URI" "$DATABASE" | tee -a /search/timings.log
hdfs dfs -du -s -h "$INDEX_URI" | sed 's/^/INDEX SIZE IN HDFS (size, with replicas): /' \
    | tee -a /search/timings.log

# 3. Start the server in the background and wait until it answers.
setsid nohup python3 server.py --port 8000 --database "$DATABASE" \
    > /search/server.log 2>&1 < /dev/null &
for _ in $(seq 1 120); do
    if python3 -c 'import urllib.request; urllib.request.urlopen("http://localhost:8000/health", timeout=2)' \
            2>/dev/null; then
        echo "search API ready on port 8000"
        exit 0
    fi
    sleep 1
done
echo "the server did not start; see /search/server.log" >&2
exit 1
