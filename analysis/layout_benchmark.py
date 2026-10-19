#!/usr/bin/env python3
"""Compare the chosen index layout with a row-per-posting layout (Part 2 report).

Runs on main after `make serve`, against the index that serve.sh just built:

    docker compose -f scripts/cs511p2-compose.yaml cp analysis main:/analysis
    docker compose -f scripts/cs511p2-compose.yaml cp resources/full/queries.txt main:/queries.txt
    docker compose -f scripts/cs511p2-compose.yaml exec main python3 /analysis/layout_benchmark.py /queries.txt

Not part of the graded pipeline. Both layouts are SQLite files loaded from the
same HDFS index and answer the same queries:

  packed  the database serve.sh loaded (/data/search.db): one row per term,
          postings packed into int64/float64 arrays sorted by score; queried
          through search/server.py's SearchIndex.
  rows    one row per posting, (term, id, score) in a WITHOUT ROWID table keyed
          by (term, id); a query is a single GROUP BY ... HAVING over the terms.

For each it reports the load time, the file size and the latency of every
query (median of repeated warm runs), and it checks that both return the same
results.
"""
import base64
import os
import sqlite3
import statistics
import subprocess
import sys
import time
from array import array

sys.path.insert(0, "/search")
from server import SearchIndex, tokenize, TOP_K  # noqa: E402

INDEX_URI = "hdfs://main:9000/search/index"
PACKED = "/data/search.db"
ROWS = "/data/search-rows.db"
REPEATS = 20


def hdfs_lines(directory):
    process = subprocess.Popen(["hdfs", "dfs", "-cat", directory + "/part-*"],
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    for raw in process.stdout:
        line = raw.decode("utf-8").rstrip("\n")
        if line:
            yield line
    process.wait()


def posting_rows():
    for line in hdfs_lines(INDEX_URI + "/impacts"):
        term, _, ids, scores, _tfs = line.split("\t")
        id_array, score_array = array("q"), array("d")
        id_array.frombytes(base64.b64decode(ids))
        score_array.frombytes(base64.b64decode(scores))
        # Within a term, ascending id: each term's rows go into its own key
        # range of the clustered (term, id) B-tree in order.
        for article_id, score in sorted(zip(id_array, score_array)):
            yield term, article_id, score


def build_rows():
    if os.path.exists(ROWS):
        os.remove(ROWS)
    started = time.monotonic()
    connection = sqlite3.connect(ROWS)
    connection.executescript("""
        PRAGMA page_size = 16384; PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF;
        PRAGMA locking_mode = EXCLUSIVE; PRAGMA temp_store = MEMORY; PRAGMA cache_size = -262144;
        CREATE TABLE docs (id INTEGER PRIMARY KEY, rank REAL NOT NULL, title TEXT NOT NULL);
        CREATE TABLE postings (term TEXT NOT NULL, id INTEGER NOT NULL, score REAL NOT NULL,
                               PRIMARY KEY (term, id)) WITHOUT ROWID;
    """)
    with connection:
        connection.executemany("INSERT INTO docs VALUES (?, ?, ?)",
                               ((int(a), float(r), t) for a, r, t in
                                (line.split("\t", 2) for line in hdfs_lines(INDEX_URI + "/docs"))))
        connection.executemany("INSERT INTO postings VALUES (?, ?, ?)", posting_rows())
    connection.close()
    return time.monotonic() - started


MATCHES_QUERY = """
    SELECT COUNT(*) FROM (SELECT id FROM postings WHERE term IN ({marks})
                          GROUP BY id HAVING COUNT(*) = {count})
"""

ROWS_QUERY = """
    SELECT p.id, SUM(p.score) AS score, d.title
    FROM postings AS p JOIN docs AS d ON d.id = p.id
    WHERE p.term IN ({marks})
    GROUP BY p.id HAVING COUNT(*) = {count}
    ORDER BY score DESC, p.id ASC LIMIT {top}
"""


def rows_search(connection, terms):
    if not terms:
        return []
    terms = sorted(terms)
    sql = ROWS_QUERY.format(marks=",".join("?" * len(terms)), count=len(terms), top=TOP_K)
    return [(score, article_id, title)
            for article_id, score, title in connection.execute(sql, terms).fetchall()]


def timed(function, terms):
    function(terms)                       # warm-up, as the grader does
    samples = []
    for _ in range(REPEATS):
        started = time.perf_counter()
        result = function(terms)
        samples.append((time.perf_counter() - started) * 1000)
    return result, statistics.median(samples)


def main(argv):
    queries = list(dict.fromkeys(line.strip() for line in open(argv[1]) if line.strip()))
    print("building the rows layout from %s ..." % INDEX_URI, flush=True)
    rows_load = build_rows()
    packed = SearchIndex(PACKED)
    rows = sqlite3.connect("file:%s?mode=ro&immutable=1" % ROWS, uri=True)
    rows.execute("PRAGMA mmap_size = 4294967296")

    print("\n%-22s %12s %12s" % ("", "packed", "rows"))
    print("%-22s %12s %12.1f" % ("load time (s)", "see serve", rows_load))
    print("%-22s %12.1f %12.1f" % ("file size (MB)", os.path.getsize(PACKED) / 1e6,
                                    os.path.getsize(ROWS) / 1e6))
    print("\nmedian latency of %d warm runs (ms):" % REPEATS)
    print("%-20s %8s %10s %10s  %s" % ("query", "matches", "packed", "rows", "same top 10"))
    packed_all, rows_all = [], []
    all_same = True
    for query in queries:
        terms = frozenset(tokenize(query))
        mine, packed_ms = timed(packed.search, terms)
        theirs, rows_ms = timed(lambda t: rows_search(rows, t), terms)
        same = [a for _, a, _ in mine] == [a for _, a, _ in theirs] and all(
            abs(s1 - s2) <= 1e-9 * max(abs(s1), 1e-300) for (s1, _, _), (s2, _, _) in zip(mine, theirs))
        all_same = all_same and same
        matches = rows.execute(MATCHES_QUERY.format(
            marks=",".join("?" * len(terms)), count=len(terms)), sorted(terms)).fetchone()[0] \
            if terms else 0
        print("%-20s %8s %10.2f %10.2f  %s" % (query, matches, packed_ms, rows_ms, "yes" if same else "NO"))
        packed_all.append(packed_ms)
        rows_all.append(rows_ms)
    for name, values in (("packed", packed_all), ("rows", rows_all)):
        ordered = sorted(values)
        p95 = ordered[min(len(ordered) - 1, int(round(0.95 * (len(ordered) - 1))))]
        print("%-7s median %.2f ms, p95 %.2f ms, max %.2f ms"
              % (name, statistics.median(values), p95, max(values)))
    os.remove(ROWS)
    return 0 if all_same else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
