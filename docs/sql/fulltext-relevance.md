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

## Why a longer document can rank first

Consider a classic FULLTEXT natural language query for the exact word `alpha`.
With the default TF-IDF algorithm, the score is `weight × tf × idf²`.
Here `tf = min(occurrences in the document, 255)`. The inverse document
frequency (`idf`) is the same for every document in this query.

If some but not all documents contain `alpha`, nine occurrences score nine times
as much as one at the same positive weight. A long document that repeats the
word can therefore outrank a short, focused document. Document length has no
effect on this score. Documents with 255 and 256 occurrences tie.

Switching to BM25 keeps the same capped count for this query. BM25 adjusts
for document length relative to the average, so a shorter document can score
higher at the same count. At a fixed length, each additional occurrence adds
less to the score until the count reaches 255.

## What FULLTEXT2 counts

FULLTEXT2 stores a count of up to 255 per term per document. For natural
language queries on an `ngram` index, the input to either scoring algorithm
depends on the query. Counts from token positions can exceed 255.

| Query | Frequency used for scoring |
| --- | --- |
| `alpha` | The number of positions of the exact word. |
| `北京` | A standalone one- or two-character CJK prefix counts once per matching document (`tf = 1`), even if it occurs repeatedly. |
| `alpha 北京` | The number of positions where the whole phrase matches, including the prefix at its required offset. |

These counts apply both with and without a pushed-down `LIMIT`. Even when
`tf = 1` for every match, BM25 can give documents of different lengths
different scores.

## Switching algorithms or index types

Changing algorithms can change both scores and the order of rows returned
by `ORDER BY score DESC`, including which rows appear under `LIMIT`. When
moving from FULLTEXT to FULLTEXT2, use `SET ft2_relevancy_algorithm='TF-IDF';`
to keep using TF-IDF. The two index types can still count matches differently.
Recheck score thresholds and rankings on representative queries.
