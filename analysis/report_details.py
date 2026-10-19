#!/usr/bin/env python3
"""Read baseline report statistics from the submitted SQLite index on main."""
import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'search'))
from server import SearchIndex, unpack


def main():
    database = sys.argv[1] if len(sys.argv) > 1 else '/data/search.db'
    index = SearchIndex(database)
    connection = sqlite3.connect('file:%s?mode=ro&immutable=1' % database, uri=True)
    result = {'meta': dict(connection.execute('SELECT key, value FROM meta'))}
    for term in ('jaguar', 'champaign'):
        df, ids, tfs = connection.execute(
            'SELECT df, ids, tfs FROM postings WHERE term=?', (term,)).fetchone()
        counts = dict(zip(unpack(ids, 'q'), unpack(tfs, 'q')))
        rows = []
        for score, pid, title in index.search({term}):
            rank = index.ranks[pid]
            position = connection.execute(
                'SELECT COUNT(*)+1 FROM docs WHERE rank > ?', (rank * (1 + 1e-6),)).fetchone()[0]
            rows.append({'id': pid, 'title': title, 'score': score, 'tf': counts[pid],
                         'pagerank': rank, 'pagerank_position': position})
        by_tf = sorted(counts, key=lambda pid: (-counts[pid], pid))
        tfidf_only = []
        for pid in by_tf[:10]:
            title = connection.execute('SELECT title FROM docs WHERE id=?', (pid,)).fetchone()[0]
            tfidf_only.append({'id': pid, 'title': title, 'tf': counts[pid]})
        result[term] = {'df': df, 'top10': rows, 'tfidf_top10': tfidf_only}
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
