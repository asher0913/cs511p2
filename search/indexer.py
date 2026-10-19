#!/usr/bin/env python3
"""CS 511 Project 2, Part 2: build the search index with Spark.

    spark-submit --master spark://main:7077 indexer.py \
        <articles_uri> <ranks_uri> <index_uri>

<articles_uri>  the JSONL articles (the input of pagerank.py)
<ranks_uri>     a ranks/ directory written by pagerank.py (id<TAB>rank)
<index_uri>     output directory, with two parts:

    docs/       id<TAB>rank<TAB>title                  one line per valid article
    impacts/    term<TAB>df<TAB>ids<TAB>scores<TAB>tfs one line per term

where ids, scores and tfs are base64-encoded little-endian arrays (int64,
float64 and int64) holding the term's postings in descending order of score, ties by
ascending id. A posting's score is its share of the search score,

    rank(id) * tf(term, id) * ln(N / df(term)),

with tf the number of times the term occurs in the article's text, df the
number of articles whose text contains it, and N the number of valid articles.
Raw TFs are retained so multi-term queries can sum the original weights
before multiplying by PageRank, with exact comparisons at score ties.

This replaces the suggested postings/ text layout (term<TAB>id:weight,...),
as Part 2 allows: folding the rank into each posting and sorting by it makes
the top 10 of a one-term query the first 10 postings, and packed arrays load
into the database without parsing 22 million id:weight strings.
"""
import base64
import json
import math
import re
import sys
from array import array
from collections import Counter
from fractions import Fraction

from pyspark.sql import SparkSession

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


def parse_article(line):
    """Return (article_id, title, text) for a valid article line, else None.

    Valid articles are those of pagerank.py: JSON objects with an integer id.
    A missing or non-string title or text counts as empty.
    """
    try:
        article = json.loads(line)
    except ValueError:
        return None
    if not isinstance(article, dict):
        return None
    article_id = article.get("id")
    if not isinstance(article_id, int) or isinstance(article_id, bool):
        return None
    title, text = article.get("title"), article.get("text")
    return (article_id,
            title if isinstance(title, str) else "",
            text if isinstance(text, str) else "")


def parse_rank(line):
    article_id, rank = line.split("\t")
    return (int(article_id), float(rank))


def build_counts(articles):
    """Keep integer term frequencies for reproducible multi-term scoring."""
    def term_counts(article):
        article_id, _, text = article
        return [(term, (article_id, tf)) for term, tf in Counter(tokenize(text)).items()]

    partitions = max(4 * articles.context.defaultParallelism, 24)
    return articles.flatMap(term_counts).groupByKey(partitions).mapValues(list)


def build_postings(articles, num_articles):
    """Return an RDD of (term, [(article_id, weight), ...]) from (id, title, text).

    weight = tf * ln(num_articles / df), as described in the module docstring.
    """
    def weigh(group):
        postings = list(group)
        idf = math.log(num_articles / len(postings))   # df = articles in the group
        return [(article_id, tf * idf) for article_id, tf in postings]

    # Grouping 22 million postings by term is the job's one large shuffle;
    # several reduce partitions per core keep each Python worker's share small.
    return build_counts(articles).mapValues(weigh)


def build_docs(articles, ranks):
    """Return an RDD of (article_id, (rank, title)) for every valid article."""
    titles = articles.map(lambda article: (article[0], article[1]))
    # Every valid article keeps its line, even if the ranks file has no entry
    # for it (rank 0.0), so docs/ always describes the whole dataset.
    return titles.leftOuterJoin(ranks) \
        .mapValues(lambda v: (v[1] if v[1] is not None else 0.0, v[0]))


def to_base64(values):
    """Little-endian bytes of an array, base64-encoded for a text line."""
    if sys.byteorder == "big":
        values.byteswap()
    return base64.b64encode(values.tobytes()).decode("ascii")


def impact_record(term, counts, rank_of, num_articles):
    """Pack impacts plus raw TFs; compare single-term ties without rounding."""
    counts = list(counts)
    idf = math.log(num_articles / len(counts))
    # IDF is constant within a term. Exact binary-rational PR*tf comparisons
    # keep genuinely different scores distinct, and break exact ties by id.
    ordered = sorted(counts, key=lambda pair: (
        -Fraction.from_float(rank_of.get(pair[0], 0.0)) * pair[1]
        if idf else Fraction(0), pair[0]))
    ids = array("q", [article_id for article_id, _ in ordered])
    scores = array("d", [rank_of.get(article_id, 0.0) * (tf * idf)
                         for article_id, tf in ordered])
    tfs = array("q", [tf for _, tf in ordered])
    return "%s\t%d\t%s\t%s\t%s" % (
        term, len(ordered), to_base64(ids), to_base64(scores), to_base64(tfs))


# --- Given code -----------------------------------------------------------------

def clean(title):
    return " ".join(title.split())


def main(argv):
    if len(argv) != 4:
        print(__doc__, file=sys.stderr)
        return 2
    articles_uri, ranks_uri, index_uri = argv[1], argv[2], argv[3].rstrip("/")

    spark = SparkSession.builder.appName("SearchIndexer").getOrCreate()
    sc = spark.sparkContext
    try:
        # Several input partitions per core: the corpus is one large file of a
        # few HDFS blocks, and tokenizing it is the job's CPU-heavy step.
        articles = sc.textFile(articles_uri, 2 * sc.defaultParallelism) \
            .map(parse_article) \
            .filter(lambda a: a is not None).cache()
        num_articles = articles.count()
        ranks = sc.textFile(ranks_uri).filter(lambda line: line.strip()).map(parse_rank)

        docs = build_docs(articles, ranks).cache()
        docs.map(lambda kv: "%d\t%.12e\t%s" % (kv[0], kv[1][0], clean(kv[1][1]))) \
            .saveAsTextFile(index_uri + "/docs")

        # 285 thousand ranks fit easily in every executor: broadcasting them
        # scores each posting where it is grouped, instead of shuffling 22
        # million postings a second time to join them with the ranks.
        rank_of = sc.broadcast(dict(docs.mapValues(lambda v: v[0]).collect()))
        build_counts(articles) \
            .map(lambda kv: impact_record(kv[0], kv[1], rank_of.value, num_articles)) \
            .saveAsTextFile(index_uri + "/impacts")
        print("INDEXED ARTICLES: %d" % num_articles)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
