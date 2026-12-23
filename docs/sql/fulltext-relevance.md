# Relevance scoring for FULLTEXT and FULLTEXT2

The index used by `MATCH ... AGAINST` determines which session variable controls
the relevance score. The two settings are independent. Changing one leaves
queries using the other index type unchanged.

| Index type | Session variable | Default | Switch to the other algorithm |
| --- | --- | --- | --- |
| Classic `FULLTEXT` | `ft_relevancy_algorithm` | `TF-IDF` | `SET ft_relevancy_algorithm='BM25';` |
| `FULLTEXT2` | `ft2_relevancy_algorithm` | `BM25` | `SET ft2_relevancy_algorithm='TF-IDF';` |

Check the current settings in the session that runs the query.

```sql
SELECT @@ft_relevancy_algorithm, @@ft2_relevancy_algorithm;
```

## How repetition and document length affect ranking

Classic FULLTEXT keeps TF-IDF as its default for compatibility. For a single
term, its score is `weight × tf × idf²`, where `tf` is the term frequency in the
document and `idf` is the inverse document frequency across the collection.
There is no document-length normalization. For example, if `alpha` occurs in
some but not all documents, nine occurrences score nine times as much as one
at the same weight. This can favor long documents that repeat the term.
Two documents with the same term frequency tie regardless of length.

BM25 reduces the benefit of each additional occurrence and adjusts for document
length relative to the average. For the same positive-weight term with nonzero
`idf` and equal frequency, the shorter document scores higher.

Changing algorithms can change both the scores and the order of rows returned
by `ORDER BY score DESC`, including which rows appear under `LIMIT`. When moving
from FULLTEXT to FULLTEXT2, set `ft2_relevancy_algorithm='TF-IDF'` explicitly
to keep using TF-IDF. Recheck score thresholds and rankings on representative
queries before switching.
