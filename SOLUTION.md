# Solution notes

CS 511 Fall 2026, Project 2. The official Makefile, README, scripts, resources,
and protected blocks are retained. The report is in `report/`; reproducible
verification results are recorded in `validation/`.

## Cluster

Three containers run Hadoop 3.3.6 and Spark 3.4.1:

| Container | HDFS | Spark |
| --- | --- | --- |
| main | NameNode and DataNode | Master and Worker |
| worker1 | DataNode | Worker |
| worker2 | DataNode | Worker |

The endpoints are `hdfs://main:9000` and `spark://main:7077`.
Each worker advertises two cores and 2 GiB; executors request 1 GiB.
HDFS and Spark daemons have 512 MiB heap caps so the cluster fits the
assignment's 8 GiB Docker memory requirement.

The common image caches the Hadoop and Spark distributions.
`download-release.sh` tries a mirror and the Apache archive, and accepts an
archive only if its SHA-512 equals the fixed digest published by Apache.
The setup scripts write the shared configuration.
Startup waits for writable HDFS, creates `/spark/checkpoints`, waits for the
Spark master, and exits with an error when a readiness deadline is exceeded.

## Distributed PageRank

The graph keeps every valid integer article ID, removes duplicate, self,
noninteger and broken links, and preserves dangling nodes.
The graph and ranks remain in Spark RDDs throughout the PageRank computation;
there is no driver-side graph/rank collection or PageRank library.

Each iteration distributes 85% of a non-dangling page's rank over its links.
The remaining mass, including all dangling rank, is spread uniformly.
Ranks retain their partitioner and are persisted. Old cached ranks are
released, and checkpoints are marked before materialization every ten
iterations. The stopping rule is L1 delta <= 1e-8 or 100 iterations.

## Search database

SQLite stores document metadata plus one row per term:

- `docs(id, rank, title)`
- `postings(term, df, ids, scores, tfs)`
- `meta(key, value)`

The posting arrays are little-endian int64 IDs, float64 single-term scores
and int64 term frequencies. The Spark indexer groups term counts and broadcasts
the small document-rank map for index construction. This is separate from
the distributed PageRank computation.

Single-term lists are ordered by exact rank times TF, then ID; the common IDF
does not change their order. A query retrieves only the leading ten IDs and
scores using SQLite `substr`. This limits data returned to Python, although
SQLite may still access underlying database pages.

Multi-term queries intersect posting lists from the shortest, retain integer
TFs, sum TF * ln(N/df), and then apply the article rank. Approximate scores
select a small envelope around the top-ten cutoff; exact rational comparisons
of stored binary ranks/IDFs decide the final ordering. No score quantization
or epsilon-based merging of distinct results is used.

The server opens the database read-only and immutable, shares a read-only rank
map, and leases SQLite connections from a thread-safe pool. The loader builds
a temporary file and atomically replaces the previous database. `serve.sh`
rebuilds from its supplied URIs, replaces the previous server, waits for
`/health`, and measures Spark build and database load separately.

## Link-spam experiment

The ten submitted pages link only to Champaign, Illinois (155765).
They use distinct IDs in 2000000000..2000000009 and never contain the query
word "champaign". The target's PageRank position changes from 30,973 to 16,325,
inside the full-credit threshold of 16,488.

`analysis/attack_analysis.py` independently evaluates stars, rings, hubs,
chains, cliques and dangling added pages with a sparse-matrix implementation.
It checks itself against all reference ranks before reporting experiments.
The ring yields position 17,339; twelve star pages are needed for the target
to enter the top ten keyword results. Only ten pages are submitted.

## Reproduction

Run from a host Bash terminal with the assignment's dependencies installed.
On macOS put GNU sed first on PATH.

```bash
make start
make test
python3 -m unittest discover -s tests -v
```

The official full-data tests cover cluster startup, graph/rank correctness,
convergence, fifteen HTTP queries, p95 latency, and the attack position.
Additional regressions cover the nine-document mathematical tie, genuinely
distinct adjacent floating-point scores, zero IDF, empty/missing/repeated
terms, an independent scoring oracle and concurrent requests.

For report measurements and query captures:

```bash
make serve RANKS=hdfs://main:9000/wiki/full/test-pagerank/ranks
python3 analysis/capture_queries.py out/report-baseline.json
python3 analysis/attack_analysis.py
```

The report distinguishes the HTTP grader latency from the distribution of
per-query medians measured by `analysis/layout_benchmark.py`.

Build and verify the Canvas archive after compiling the report:

```bash
python3 tools/package_submission.py ../cs511p2_submission.zip
```

It contains one report PDF and the `cs511p2/` source directory, excluding
Git metadata, outputs, caches, downloaded full datasets and the duplicate
repository report folder. One group member submits the ZIP on Canvas.
