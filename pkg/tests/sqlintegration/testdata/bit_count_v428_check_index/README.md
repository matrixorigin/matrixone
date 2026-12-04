# MatrixOne v4.2.8 BIT_COUNT CHECK and secondary-index archives

These physical v1 DUMP TABLE outputs came from the official Linux x86-64
v4.2.8 binary (release commit 10d204b8763f19b2b37ba2147d1d4c1a7828d6d4).
Each manifest retains the source CREATE statement. The named CHECK and index
fixtures contain `(1,3.9),(2,1.0),(3,NULL)` in the `id,d` columns. The anonymous
CHECK fixture contains only `(1,3.9)`. Flush the table before dumping and flush
the backing `ix_d` relation for the index fixture. The compound CHECK fixture
contains `(1,3.9),(2,1.0),(3,NULL),(4,0.0)` and exercises conjunction, disjunction,
negation, and exclusive disjunction of verified comparisons.

In this release, the CHECK accepts `3.9` and rejects `2.9`. The recovered CHECK
must enforce those results on subsequent INSERT and UPDATE. The anonymous
CHECK archive also witnesses the release-generated constraint name.
