"""Independent search checks; no Docker or PySpark installation required.

Run: python3 -m unittest discover -s tests -v
"""
import base64
import importlib.util
import math
import random
import sqlite3
import sys
import tempfile
import types
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from fractions import Fraction
from itertools import combinations
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]


def load_module(name, relative):
    spec = importlib.util.spec_from_file_location(name, ROOT / relative)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# Import pure packing helpers without creating a fake RDD implementation.
stub_sql = types.ModuleType('pyspark.sql')
stub_sql.SparkSession = object
with patch.dict(sys.modules, {'pyspark': types.ModuleType('pyspark'),
                              'pyspark.sql': stub_sql}):
    indexer = load_module('tested_indexer', 'search/indexer.py')
loader = load_module('tested_loader', 'search/load.py')
server = load_module('tested_server', 'search/server.py')


class SearchChecks(unittest.TestCase):
    def make_index(self, texts, ranks):
        directory = tempfile.TemporaryDirectory(prefix='cs511p2-test-')
        self.addCleanup(directory.cleanup)
        path = str(Path(directory.name) / 'search.db')
        connection = sqlite3.connect(path)
        connection.executescript(loader.SCHEMA)
        connection.executemany('INSERT INTO docs VALUES (?,?,?)', [
            (pid, ranks[pid], 'Article %d' % pid) for pid in texts])
        counts = {pid: Counter(indexer.tokenize(text)) for pid, text in texts.items()}
        terms = set().union(*(c.keys() for c in counts.values()))
        for term in terms:
            postings = [(pid, c[term]) for pid, c in counts.items() if c[term]]
            name, df, ids, scores, tfs = indexer.impact_record(
                term, postings, ranks, len(texts)).split('\t')
            connection.execute('INSERT INTO postings VALUES (?,?,?,?,?)', (
                name, int(df), base64.b64decode(ids), base64.b64decode(scores),
                base64.b64decode(tfs)))
        connection.execute('CREATE UNIQUE INDEX postings_term ON postings(term)')
        connection.execute("INSERT INTO meta VALUES ('articles', ?)", (str(len(texts)),))
        connection.commit()
        connection.close()
        index = server.SearchIndex(path)
        def close_connections():
            while not index.pool.empty():
                index.pool.get_nowait().close()
        self.addCleanup(close_connections)
        return index, counts

    def oracle(self, query, counts, ranks):
        terms = set(indexer.tokenize(query))
        if not terms:
            return []
        dfs = {term: sum(c[term] > 0 for c in counts.values()) for term in terms}
        if not all(dfs.values()):
            return []
        idfs = {term: Fraction.from_float(math.log(len(counts) / df))
                for term, df in dfs.items()}
        result = []
        for pid, c in counts.items():
            if all(c[t] for t in terms):
                score = Fraction.from_float(ranks[pid]) * sum(
                    (c[t] * idfs[t] for t in terms), Fraction(0))
                result.append((score, pid, 'Article %d' % pid))
        return sorted(result, key=lambda row: (-row[0], row[1]))[:10]

    def test_nine_article_equal_score_ids(self):
        texts = dict.fromkeys(range(1, 10), '')
        texts.update({1: 'cat dog dog dog', 2: 'cat cat dog dog'})
        index, _ = self.make_index(texts, dict.fromkeys(texts, 1 / 9))
        results = index.search({'cat', 'dog'})
        self.assertEqual([row[1] for row in results], [1, 2])
        self.assertEqual(results[0][0], results[1][0])

    def test_close_distinct_scores_are_not_rounded_to_a_tie(self):
        texts = {1: 'cat dog', 2: 'cat dog', 3: ''}
        ranks = {1: .2, 2: math.nextafter(.2, math.inf), 3: .6}
        index, _ = self.make_index(texts, ranks)
        self.assertEqual([r[1] for r in index.search({'cat', 'dog'})], [2, 1])

    def test_equal_scores_at_the_top_ten_boundary(self):
        texts = dict.fromkeys(range(1, 20), '')
        for pid in range(1, 13):
            texts[pid] = 'cat dog dog dog' if pid % 2 else 'cat cat dog dog'
        index, _ = self.make_index(texts, dict.fromkeys(texts, 1 / 19))
        self.assertEqual([r[1] for r in index.search({'cat', 'dog'})],
                         list(range(1, 11)))

    def test_zero_idf_ties_and_top_ten(self):
        texts = {i: 'cat dog' for i in range(20, 0, -1)}
        ranks = {i: i / 210 for i in texts}
        index, _ = self.make_index(texts, ranks)
        for query in ({'cat'}, {'cat', 'dog'}):
            result = index.search(query)
            self.assertEqual([r[1] for r in result], list(range(1, 11)))
            self.assertTrue(all(r[0] == 0 for r in result))

    def test_empty_missing_and_repeated_terms(self):
        index, _ = self.make_index({1: 'cat dog', 2: ''}, {1: .5, 2: .5})
        for query in (set(), {'missing'}, {'cat', 'missing'}):
            self.assertEqual(index.search(query), [])
        self.assertEqual(index.search(['cat', 'cat']), index.search({'cat'}))
        self.assertAlmostEqual(index.search({'cat'})[0][0], .5 * math.log(2))

    def test_randomized_oracle_and_concurrent_requests(self):
        rng = random.Random(511)
        vocab = ['cat', 'dog', 'river', 'music', 'computer', 'science', "don't"]
        texts = {i: ' '.join(rng.choices(vocab, k=rng.randrange(35)))
                 for i in range(1, 61)}
        raw = {i: rng.random() + .1 for i in texts}
        total = sum(raw.values())
        ranks = {i: r / total for i, r in raw.items()}
        index, counts = self.make_index(texts, ranks)
        queries = [' '.join(c) for n in range(1, 5) for c in combinations(vocab, n)]
        def check(query):
            expected = self.oracle(query, counts, ranks)
            actual = index.search(set(indexer.tokenize(query)))
            self.assertEqual([r[1:] for r in actual], [r[1:] for r in expected], query)
            for got, want in zip(actual, expected):
                self.assertTrue(math.isclose(got[0], float(want[0]), rel_tol=1e-14))
        for query in queries:
            check(query)
        with ThreadPoolExecutor(max_workers=24) as pool:
            list(pool.map(check, queries * 8))


if __name__ == '__main__':
    unittest.main()
