# Verification record

Verified on October 19, 2026 using a fresh three-container deployment on an
8 GiB / 6 CPU Docker VM. Containers use Ubuntu 22.04, Java 8, Python 3.10.12,
Hadoop 3.3.6 and Spark 3.4.1; the validation host is macOS with GNU sed first
on PATH and the containers run Linux ARM64.

The original grading scripts and resources are byte-identical to official
starter commit `ae028a48cd8053dad3191ce5c4bfdeedc2dd8a9e`.
All Docker/setup/start protected blocks and the provided PageRank/HTTP code
are retained. Search index output changes follow Part 2's layout permission.

## Official full-data tests

```bash
make start
make test
```

Exit status: 0. Cluster 10/10, PageRank 30/30, Search API 20/20,
Search engineering 10/10; total **70/70**.
All 15 HTTP queries passed, p95 was 4.1 ms against the 200 ms limit.
The attack reached PageRank position 16,325 against the 16,488 full-credit
threshold. The detailed output is in `official-tests.txt`.

The remaining 30 report points are awarded by course staff. The accompanying
report answers each requested item and distinguishes measured results,
independent simulations and estimates.

## Additional regressions

```bash
python3 -m unittest discover -s tests -v
```

Six test groups passed, including independent scoring checks and 24-thread
concurrent searches. They cover equal scores, the top-ten tie boundary,
adjacent but genuinely distinct floating-point scores, zero IDF, empty
queries, missing terms, repeated terms and empty-text articles in N.
See `regression-tests.txt`.

## Report reproduction

The baseline report service uses the submitted PageRank output at
`hdfs://main:9000/wiki/full/test-pagerank/ranks`, not reference ranks.
The attack service uses `hdfs://main:9000/wiki/full/test-attack/ranks` and
`hdfs://main:9000/wiki/full/attack/input`.
The saved baseline/attack query captures and layout measurements accompany
this record.

`analysis/attack_analysis.py` was rerun on the downloaded full dataset.
It matches all reference ranks to a maximum relative difference of
5.3e-13, reproduces the baseline/star positions, compares six structures,
and confirms that twelve star pages reach the keyword top ten.
See `attack-analysis.txt`.

The Canvas archive is produced by `tools/package_submission.py`, which
checks archive integrity and byte equality to the final sources and PDF.

The final runtime, regression test and packaging helper checksums are
recorded in `sources.sha256`. From the project root, verify them with:

```bash
shasum -a 256 -c validation/sources.sha256
```
