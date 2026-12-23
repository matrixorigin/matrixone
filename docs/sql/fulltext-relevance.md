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

Classic FULLTEXT uses TF-IDF by default. For a single exact term, the score is
`weight × tf × idf²`, where `tf = min(occurrences in the document, 255)` and
`idf` is the inverse document frequency across the collection. Document length
does not affect this score. For example, if `alpha` occurs in some but not all
documents, nine occurrences score nine times as much as one at the same weight.
The score stops increasing at 255, so documents with 255 and 256 occurrences
tie even if their lengths differ.

BM25 on classic FULLTEXT uses the same capped `tf` and adjusts for document
length relative to the average. For a positive-weight term with nonzero `idf`,
each repetition adds less to the score at a fixed length until `tf` reaches
255. Further repetitions add nothing at that length. With equal capped `tf`,
a shorter document can still score higher than a longer one.

FULLTEXT2 also caps the frequency stored in each term posting at 255. Its
natural language queries count phrase matches from token positions, even for
a single exact term, so that cap does not apply to those counts.

Changing algorithms can change both the scores and the order of rows returned
by `ORDER BY score DESC`, including which rows appear under `LIMIT`. When moving
from FULLTEXT to FULLTEXT2, set `ft2_relevancy_algorithm='TF-IDF'` explicitly
to keep using TF-IDF. Recheck score thresholds and rankings on representative
queries before switching.
