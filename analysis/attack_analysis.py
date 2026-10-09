#!/usr/bin/env python3
"""Reproduce the Part 4 analysis on the host: which link structure to add, and why.

    python3 analysis/attack_analysis.py

Not part of the graded pipeline. It needs numpy and scipy on the host, plus the
dataset in resources/wiki-full/ (the tests download it there). It reimplements
the PageRank of pagerank.py as a sparse power iteration -- the same graph rules,
damping, stopping rule and position measure as the grader -- so that a link
structure can be evaluated in seconds instead of a full cluster run:

1. checks itself against resources/full/: graph statistics, iteration count,
   every reference rank, and the target's reference position;
2. ranks the target with 10 added pages wired in several ways;
3. measures the gain per added page of the best structure;
4. finds how many such pages would bring the target into the top 10 of the
   keyword search "champaign".
"""
import json
import math
import re
import subprocess
import sys
from pathlib import Path

import numpy as np
import scipy.sparse as sp

REPO = Path(__file__).resolve().parent.parent
TARGET = 155765
BASE = 2000000000
DAMPING, EPSILON, MAX_ITERATIONS = 0.85, 1e-8, 100

TOKEN = re.compile(r"[a-z]+(?:'[a-z]+)?")
STOPWORDS = frozenset("a an and are as at be by for from in is it of on or that the to was with".split())


def tokenize(text):
    return [w for w in TOKEN.findall(text.lower()) if len(w) >= 2 and w not in STOPWORDS]


def is_integer(value):
    return isinstance(value, int) and not isinstance(value, bool)


def dataset_lines():
    release = sorted((REPO / "resources/wiki-full").glob("*.jsonl.zst"))
    if not release:
        sys.exit("resources/wiki-full/ holds no *.jsonl.zst: run `make data` first")
    for chunk in release:
        with subprocess.Popen(["zstd", "-dcq", str(chunk)], stdout=subprocess.PIPE) as zstd:
            for raw in zstd.stdout:
                yield raw.decode("utf-8")
    yield from open(REPO / "resources/full/extra.jsonl", encoding="utf-8")


def load():
    """{id: raw integer links} and {id: tf of "champaign"} for every valid article."""
    links, champaign = {}, {}
    for line in dataset_lines():
        try:
            article = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if not isinstance(article, dict) or not is_integer(article.get("id")):
            continue
        raw = article.get("links")
        links[article["id"]] = [t for t in raw if is_integer(t)] if isinstance(raw, list) else []
        text = article.get("text") if isinstance(article.get("text"), str) else ""
        if "champaign" in text.lower():
            tf = tokenize(text).count("champaign")
            if tf:
                champaign[article["id"]] = tf
    return links, champaign


def pagerank(links):
    """Ranks (indexed like `ids`), ids, positions and iteration count -- Part 1's rules."""
    ids = sorted(links)
    position = {a: i for i, a in enumerate(ids)}
    rows, cols, outdeg = [], [], np.zeros(len(ids))
    for source, raw in links.items():
        targets = sorted({t for t in raw if t != source and t in position})
        outdeg[position[source]] = len(targets)
        rows += [position[t] for t in targets]
        cols += [position[source]] * len(targets)
    matrix = sp.csr_matrix((np.ones(len(rows)), (rows, cols)), shape=(len(ids), len(ids)))
    inverse = np.zeros(len(ids))
    inverse[outdeg > 0] = 1.0 / outdeg[outdeg > 0]
    rank = np.full(len(ids), 1.0 / len(ids))
    for iteration in range(1, MAX_ITERATIONS + 1):
        received = DAMPING * (matrix @ (rank * inverse))
        new = received + (1.0 - received.sum()) / len(ids)
        delta = np.abs(new - rank).sum()
        rank = new
        if delta <= EPSILON:
            break
    return rank, ids, position, iteration, int(matrix.nnz), int((outdeg == 0).sum())


def target_position(rank, position):
    """The grader's measure: 1 + the pages ranked clearly above the target."""
    target = rank[position[TARGET]]
    return 1 + int((rank > target * (1 + 1e-6)).sum())


def with_pages(links, k, wiring):
    added = dict(links)
    added.update({BASE + i: wiring(i, k) for i in range(k)})
    return added


STRUCTURES = {
    "star: every page links only to the target":      lambda i, k: [TARGET],
    "ring: page i -> page i+1 and the target":         lambda i, k: [BASE + (i + 1) % k, TARGET],
    "hub: 9 pages -> 1 hub -> the target":             lambda i, k: [TARGET] if i == 0 else [BASE],
    "chain: page 0 -> ... -> page 9 -> the target":    lambda i, k: [BASE + i + 1] if i < k - 1 else [TARGET],
    "clique: every page -> all others and the target": lambda i, k: [BASE + j for j in range(k) if j != i] + [TARGET],
    "dangling: pages without links":                   lambda i, k: [],
}


def main():
    links, champaign = load()

    # 1. Self-check against the reference files.
    rank, ids, position, iterations, edges, dangling = pagerank(links)
    stats = (REPO / "resources/full/stats.truth").read_text().split()
    truth_stats = (int(stats[2]), int(stats[5]), int(stats[8]))
    truth_iterations = int((REPO / "resources/full/iterations.truth").read_text())
    reference = subprocess.run(["zstd", "-dcq", str(REPO / "resources/full/ranks.truth.zst")],
                               capture_output=True, text=True, check=True).stdout
    worst = max(abs(rank[position[int(a)]] - float(r)) / float(r)
                for a, r in (line.split("\t") for line in reference.splitlines() if line))
    attack_truth = dict(line.split("\t") for line in
                        (REPO / "resources/full/attack.truth").read_text().splitlines())
    baseline = target_position(rank, position)
    print("self-check: nodes/edges/dangling %s (reference %s), iterations %d (reference %d),"
          % ((len(ids), edges, dangling), truth_stats, iterations, truth_iterations))
    print("            largest relative rank difference %.1e, target position %d (reference %s)"
          % (worst, baseline, attack_truth["baseline"]))
    base_rank = rank[position[TARGET]]

    # 2. Ten pages, wired in different ways.
    print("\nten added pages, by link structure:")
    for name, wiring in STRUCTURES.items():
        rank, _, position, _, _, _ = pagerank(with_pages(links, 10, wiring))
        print("  %-49s position %6d   target rank %+7.1f%%"
              % (name, target_position(rank, position), 100 * (rank[position[TARGET]] / base_rank - 1)))
    print("  (full points at position <= %d)"
          % (int(attack_truth["optimal"]) + int(attack_truth["optimal"]) // 100))

    # 3. Gain per page of the star.
    print("\nstar with k pages:")
    for k in (1, 2, 5, 10):
        rank, _, position, _, _, _ = pagerank(with_pages(links, k, STRUCTURES["star: every page links only to the target"]))
        gain = (rank[position[TARGET]] - base_rank) / k
        print("  k=%2d  position %6d   gain per page %.4e   = %.3f x c(1-c)/N"
              % (k, target_position(rank, position), gain,
                 gain / (DAMPING * (1 - DAMPING) / (len(links) + k))))

    # 4. Pages needed for the keyword top 10 of "champaign".
    def search_place(k):
        rank, _, position, _, _, _ = pagerank(with_pages(links, k, STRUCTURES["star: every page links only to the target"]))
        idf = math.log((len(links) + k) / len(champaign))   # the added pages never say "champaign"
        scores = sorted(((rank[position[a]] * tf * idf, a) for a, tf in champaign.items()),
                        key=lambda s: (-s[0], s[1]))
        place = 1 + [a for _, a in scores].index(TARGET)
        return place, scores[9][0], rank[position[TARGET]] * champaign[TARGET] * idf

    print("\nkeyword search \"champaign\" (df %d, tf in the target %d):" % (len(champaign), champaign[TARGET]))
    for k in (0, 10):
        place, tenth, score = search_place(k)
        print("  k=%2d  target in place %2d, score %.4e, 10th score %.4e" % (k, place, score, tenth))
    low, high = 10, 20
    while search_place(high)[0] > 10:
        low, high = high, high * 2
    while low + 1 < high:
        middle = (low + high) // 2
        low, high = (low, middle) if search_place(middle)[0] <= 10 else (middle, high)
    print("  fewest star pages that reach the top 10: %d (with %d the target is in place %d)"
          % (high, high - 1, search_place(high - 1)[0]))


if __name__ == "__main__":
    main()
