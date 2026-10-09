#!/usr/bin/env python3
"""CS 511 Project 2, Part 2: the search REST API (runs on main).

    python3 server.py [--port 8000] [--database /data/search.db]

API (the tests rely on it exactly):

    GET /search?q=<query>   ->  200, application/json
        {"query": "<query>",
         "results": [{"id": 155765, "title": "Champaign, Illinois", "score": 1.2e-05}, ...]}
    GET /health             ->  200 once the server can answer queries

Search: split the query into terms with tokenize() (the Project 1 rules) and
keep the distinct terms. An article matches when its text contains every term.
Its score is

    score = PageRank(article) * sum over the terms t of tf(t, article) * ln(N / df(t))

(tf, df and N as in indexer.py). Return the 10 best matches, ordered by
descending score and then ascending id; a query without terms or without
matches returns an empty list.

Only SearchIndex (marked TODO) needs to be written; the HTTP handling is
given. Use any database you like (see serve.sh).
"""
import argparse
import heapq
import json
import queue
import re
import sqlite3
import sys
from array import array
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

TOP_K = 10

# Tokenization rules of Project 1.
TOKEN_PATTERN = re.compile(r"[a-z]+(?:'[a-z]+)?")
MIN_TOKEN_LENGTH = 2
STOPWORDS = frozenset(
    "a an and are as at be by for from in is it of on or that the to was with".split()
)


def tokenize(text):
    """Project 1 tokenizer: lowercase, match TOKEN_PATTERN, drop short words and stopwords."""
    return [word for word in TOKEN_PATTERN.findall(text.lower())
            if len(word) >= MIN_TOKEN_LENGTH and word not in STOPWORDS]


def unpack(blob, typecode, count=None):
    """Decode a little-endian packed array written by indexer.py (first `count` items)."""
    values = array(typecode)
    values.frombytes(blob if count is None else blob[:count * values.itemsize])
    if sys.byteorder == "big":
        values.byteswap()
    return values


class SearchIndex:
    """Answers queries from the database that serve.sh loaded.

    The SQLite file holds one row per term with the term's postings packed into
    two arrays, sorted by descending score: each posting already carries
    rank(article) * tf * ln(N / df), the article's share of the search score for
    that term. A query therefore needs one index lookup per term, and

    * one term: the top 10 are the first 10 postings, read without decoding the
      rest of the list;
    * several terms: the article set is the intersection of the lists, found by
      walking from the shortest list, and an article's score is the sum of its
      shares, i.e. rank * sum of weights.
    """

    def __init__(self, database):
        """Connect to your database; load what should stay in memory.

        `database` is the --database option (useful if your database is a
        file); ignore it otherwise. Called once, when the server starts.
        """
        # serve.sh never rewrites a file a server has open (it stops the server
        # and renames a new file into place), so the file can be opened
        # read-only and immutable: SQLite then skips all locking.
        self.uri = "file:%s?mode=ro&immutable=1" % database
        # The HTTP server starts a thread per request, so connections come
        # from a pool instead of from thread-local storage, which would open a
        # new connection for every request. The pool grows to the number of
        # requests served at once and then reuses its connections.
        self.pool = queue.LifoQueue()
        connection = self._connect()
        self.num_articles = int(connection.execute(
            "SELECT value FROM meta WHERE key = 'articles'").fetchone()[0])
        self.pool.put(connection)

    def _connect(self):
        connection = sqlite3.connect(self.uri, uri=True, check_same_thread=False)
        # Read pages straight from a shared memory map of the file: every
        # connection uses the operating system's page cache instead of copying
        # pages into a private cache of its own.
        connection.execute("PRAGMA mmap_size = 4294967296")
        return connection

    @contextmanager
    def connection(self):
        try:
            connection = self.pool.get_nowait()
        except queue.Empty:
            connection = self._connect()
        try:
            yield connection
        finally:
            self.pool.put(connection)

    def search(self, terms):
        """Return the top TOP_K [(score, article_id, title)] for a set of terms.

        Called concurrently from several threads (one per request). An
        article matches when it contains every term; see the module docstring
        for the score. Return [] when there are no terms or no matches.
        """
        if not terms:
            return []
        terms = sorted(terms)
        with self.connection() as connection:
            rows = connection.execute(
                "SELECT df, ids, scores FROM postings WHERE term IN (%s)"
                % ",".join("?" * len(terms)), terms).fetchall()
            if len(rows) < len(terms):          # some term occurs nowhere
                return []

            if len(rows) == 1:
                # Postings are stored best first, ties by id: read only the top.
                _, ids, scores = rows[0]
                top = list(zip(unpack(scores, "d", TOP_K), unpack(ids, "q", TOP_K)))
            else:
                # Walk from the shortest list, so every step can only shrink
                # the candidate set; each list adds its share to the survivors.
                rows.sort(key=lambda row: row[0])
                _, ids, scores = rows[0]
                found = dict(zip(unpack(ids, "q"), unpack(scores, "d")))
                for _, ids, scores in rows[1:]:
                    previous = found.get
                    found = {article_id: share + previous(article_id)
                             for article_id, share in zip(unpack(ids, "q"), unpack(scores, "d"))
                             if article_id in found}
                    if not found:
                        return []
                best = heapq.nsmallest(TOP_K, found.items(), key=lambda kv: (-kv[1], kv[0]))
                top = [(score, article_id) for article_id, score in best]

            titles = dict(connection.execute(
                "SELECT id, title FROM docs WHERE id IN (%s)" % ",".join("?" * len(top)),
                [article_id for _, article_id in top]).fetchall())
        return [(score, article_id, titles.get(article_id, "")) for score, article_id in top]


# --- Given code -----------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    index = None

    def send_json(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        url = urlparse(self.path)
        if url.path == "/health":
            return self.send_json(200, {"status": "ok"})
        if url.path != "/search":
            return self.send_json(404, {"error": "not found"})
        query = parse_qs(url.query).get("q", [""])[0]
        results = self.index.search(frozenset(tokenize(query)))
        self.send_json(200, {"query": query, "results": [
            {"id": article_id, "title": title, "score": score}
            for score, article_id, title in results]})

    def log_message(self, *args):
        pass  # keep the log quiet


def main(argv):
    parser = argparse.ArgumentParser(description="Search REST API")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--database", default="/data/search.db",
                        help="where serve.sh put the index (if your database uses a file)")
    args = parser.parse_args(argv[1:])
    Handler.index = SearchIndex(args.database)
    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    print("serving on port %d" % args.port, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    sys.exit(main(sys.argv))
