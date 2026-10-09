# Solution notes

CS 511 FA 2026, Project 2. This file documents the completed implementation;
`README.md` is the unmodified course template.

`make test` scores **70/70** from a clean `make start`, on a Docker VM with 6
CPUs and 8 GB of memory (the handout's minimum):

| Part | Test | Score |
| ---- | ---- | ----- |
| 0 | cluster: 3 DataNodes, 3 executors, checkpoint directory | 10/10 |
| 1 | graph records and statistics, rank values, order, convergence | 30/30 |
| 2 | 15/15 queries, p95 latency 2.2 ms | 20/20 |
| 4 | target 155765 moved from position 30,973 to 16,325 | 10/10 |

## Files

| file | part | role |
| ---- | ---- | ---- |
| `cs511p2-common.Dockerfile` | 0 | Hadoop 3.3.6 and Spark 3.4.1 under `/opt`, from Project 1 |
| `cs511p2-configure.sh` | 0 | new: the one configuration shared by all three nodes |
| `cs511p2-main.Dockerfile` | 0, 2 | adds the `sqlite3` shell; the search database lives on main only |
| `setup-main.sh`, `setup-worker.sh` | 0 | write the configuration; main also creates `/data` for the database |
| `start-main.sh` | 0 | NameNode, DataNode, `/spark/checkpoints`, Spark master and worker |
| `start-worker.sh` | 0 | DataNode and Spark worker |
| `pagerank.py` | 1 | graph cleaning and PageRank with RDD operations |
| `search/indexer.py` | 2 | Spark job: per-term posting lists, scored and sorted |
| `search/load.py` | 2 | new: streams the index from HDFS into SQLite |
| `search/server.py` | 2 | `SearchIndex`: answers queries from SQLite |
| `search/serve.sh` | 2 | rebuild, load, restart the server; times build and load separately |
| `attack.jsonl` | 4 | ten pages, each linking only to the target |
| `analysis/attack_analysis.py` | 4 | new, host-side: reproduces the Part 4 numbers with numpy/scipy |
| `analysis/layout_benchmark.py` | 2 | new, runs on main: compares the chosen layout with a row-per-posting one |

`scripts/`, `resources/`, `Makefile`, `README.md` and every `DO NOT MODIFY`
block are unchanged.

## Part 0: the cluster

The Project 1 cluster carries over: each node starts its own daemons, all three
share one configuration, and the downloads live in the common image so editing
a script never re-downloads Hadoop or Spark. Three things changed.

- **Two cores per worker.** Project 1 ran one core per worker because its Pi
  benchmark drew points from a single `java.util.Random` shared by concurrent
  task threads, which biased the estimate. Project 2 does no random sampling,
  so the second core simply halves the time of each PageRank iteration.
- **A memory budget for 8 GB.** Each node runs a 1 GB executor, main a 1 GB
  driver, and every HDFS and Spark daemon is capped at 512 MB. Without the cap a
  daemon may grow to a quarter of the machine's memory.
- **`/spark/checkpoints`** is created by `start-main.sh` once the NameNode has
  left safe mode, retried until it succeeds.

## Part 1: PageRank

`build_graph` keeps valid articles and drops self-links, duplicates and broken
links with one join against the set of valid ids; a `cogroup` then attaches the
surviving targets to every article, so dangling pages keep their place.

Each iteration has exactly one shuffle. `links` and `ranks` share a
partitioner, so joining them is narrow; only `reduceByKey`, which sums the
contributions by target, moves data between nodes. The leftover rank
`1 - sum(received)` covers both the teleport share and the rank of dangling
pages, and also absorbs floating-point drift so the ranks keep summing to 1.
New ranks are persisted and, every tenth iteration, checkpointed before the
first action computes them; the previous ranks are then released.

The full dataset converges in 51 iterations, about 3 minutes. Every delta
matches an independent numpy implementation to the printed precision.

## Part 2: the search API

**SQLite, one row per term, postings packed and pre-scored.** The indexer
multiplies each posting's weight `tf * ln(N / df)` by the article's PageRank
(broadcast to the executors rather than joined against 22 million postings)
and sorts each term's postings by that score. A posting list is stored as two
packed arrays, int64 ids and float64 scores, in one SQLite row.

- A one-term query reads only the first 10 postings of one row.
- A multi-term query starts from the shortest list and intersects, summing the
  per-term scores, which equals rank times the sum of the weights.
- The server opens the file read-only and immutable (no locking), memory-maps
  it so connections share the operating system's page cache, and reuses
  connections from a pool because the HTTP server starts a thread per request.

Measured on the full dataset, with `analysis/layout_benchmark.py` for the
comparison. Latencies are in-process medians of 20 warm runs per query.

| | packed (chosen) | one row per posting |
| --- | --- | --- |
| index build (Spark) | 34.5 s | same index |
| database load | 4.7 s | 20.2 s |
| database file | 429 MB | 617 MB |
| query median / p95 / max | 0.03 / 1.18 / 2.18 ms | 2.30 / 8.81 / 12.30 ms |

Both layouts return identical results for all 15 graded queries. Through HTTP,
the graded run measured a median of 0.9 ms and a p95 of 2.2 ms.

## Part 4: search engineering

Every added page links only to the target. A page that nobody links to holds
only its teleport share, about `(1 - c) / N`, and passes `c` of it on, so each
page adds `c (1 - c) / N` to the target's rank: 4.58e-7, against a baseline of
3.85e-6. Ten pages more than double the target's rank. Any wiring that routes
rank through other spam pages first loses another 15% at every hop.

| ten pages wired as | target position |
| --- | --- |
| star: each page links only to the target | **16,325** |
| ring: page i links to page i+1 and the target | 17,339 (measured with `make test-attack`) |
| hub: nine pages feed one page that links to the target | 17,378 |
| chain: page 0 to page 9, then the target | 20,912 |
| clique: every page links to all others and the target | 22,414 |
| no links | 30,973 |

The ring was measured with `make test-attack`; the other rows come from
`analysis/attack_analysis.py`, whose PageRank matches the reference ranks to a
relative 5e-13 and reproduces the reference positions.

Run the analysis on the host after `make data`:

```bash
python3 analysis/attack_analysis.py
```
