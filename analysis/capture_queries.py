#!/usr/bin/env python3
"""Save the report queries from the currently running HTTP service."""
import argparse
import json
from pathlib import Path
from urllib.parse import quote
from urllib.request import urlopen

QUERIES = ('illinois', 'computer science', 'olympic games', 'river france',
           'music', 'jaguar', 'champaign')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    result = {}
    for query in QUERIES:
        with urlopen('http://localhost:8000/search?q=' + quote(query), timeout=30) as response:
            body = json.load(response)
        assert body['query'] == query
        result[query] = body['results']
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2, ensure_ascii=False) + '\n')
    print('Saved seven HTTP queries to', args.output)


if __name__ == '__main__':
    main()
