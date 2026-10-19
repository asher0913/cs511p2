#!/usr/bin/env python3
"""CS 511 Project 2, Part 2: load the index written by indexer.py into SQLite.

    python3 load.py <index_uri> <database>

Streams docs/ and impacts/ out of HDFS with `hdfs dfs -cat` and writes a fresh
SQLite file, so memory use stays flat however large the index is:

    docs      (id INTEGER PRIMARY KEY, rank REAL, title TEXT)
    postings  (term TEXT UNIQUE, df INTEGER, ids BLOB, scores BLOB, tfs BLOB)
    meta      (key TEXT PRIMARY KEY, value TEXT)

ids, scores and tfs are the packed arrays of indexer.py, stored
as-is: a posting list is one row, read with one index lookup. The file is built
under a temporary name and renamed into place, so a reader never sees a
half-written database.
"""
import base64
import os
import sqlite3
import subprocess
import sys
import tempfile
import time

SCHEMA = """
PRAGMA page_size = 16384;
PRAGMA journal_mode = OFF;
PRAGMA synchronous = OFF;
PRAGMA locking_mode = EXCLUSIVE;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -131072;
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID;
CREATE TABLE docs (id INTEGER PRIMARY KEY, rank REAL NOT NULL, title TEXT NOT NULL);
CREATE TABLE postings (term TEXT NOT NULL, df INTEGER NOT NULL,
                       ids BLOB NOT NULL, scores BLOB NOT NULL, tfs BLOB NOT NULL);
"""


def hdfs_lines(directory):
    """Yield the lines of every part file of an HDFS output directory."""
    with tempfile.TemporaryFile() as errors:
        process = subprocess.Popen(["hdfs", "dfs", "-cat", directory + "/part-*"],
                                   stdout=subprocess.PIPE, stderr=errors)
        for raw in process.stdout:
            line = raw.decode("utf-8").rstrip("\r\n")
            if line:
                yield line
        if process.wait() != 0:
            errors.seek(0)
            sys.exit("hdfs dfs -cat %s/part-* failed:\n%s"
                     % (directory, errors.read().decode("utf-8", "replace")))


def doc_rows(index_uri):
    for line in hdfs_lines(index_uri + "/docs"):
        article_id, rank, title = line.split("\t", 2)
        yield int(article_id), float(rank), title


def posting_rows(index_uri):
    for line in hdfs_lines(index_uri + "/impacts"):
        term, df, ids, scores, tfs = line.split("\t")
        yield (term, int(df), base64.b64decode(ids), base64.b64decode(scores),
               base64.b64decode(tfs))


def main(argv):
    if len(argv) != 3:
        print(__doc__, file=sys.stderr)
        return 2
    index_uri, database = argv[1].rstrip("/"), argv[2]
    started = time.monotonic()

    building = database + ".building"
    if os.path.exists(building):
        os.remove(building)
    connection = sqlite3.connect(building)
    connection.executescript(SCHEMA)

    with connection:   # one transaction for the whole load
        connection.executemany("INSERT INTO docs VALUES (?, ?, ?)", doc_rows(index_uri))
        connection.executemany("INSERT INTO postings VALUES (?, ?, ?, ?, ?)",
                               posting_rows(index_uri))
    # Building the index after the rows are in sorts the terms once, which is
    # much faster than keeping a B-tree ordered through a million inserts.
    connection.execute("CREATE UNIQUE INDEX postings_term ON postings (term)")

    articles = connection.execute("SELECT COUNT(*) FROM docs").fetchone()[0]
    terms, postings = connection.execute("SELECT COUNT(*), SUM(df) FROM postings").fetchone()
    with connection:
        connection.executemany("INSERT INTO meta VALUES (?, ?)", [
            ("articles", str(articles)), ("terms", str(terms)),
            ("postings", str(postings or 0)), ("index_uri", index_uri),
            ("built", time.strftime("%Y-%m-%dT%H:%M:%S%z"))])
    connection.close()
    os.replace(building, database)

    print("DATABASE LOADED: %d articles, %d terms, %d postings" % (articles, terms, postings or 0))
    print("DATABASE SIZE: %d bytes" % os.path.getsize(database))
    print("DATABASE LOAD SECONDS: %.1f" % (time.monotonic() - started))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
