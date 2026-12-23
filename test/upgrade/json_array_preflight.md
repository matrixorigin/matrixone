# Review JSON comparisons before a 4.2 upgrade

Use this inventory when moving to a build containing the empty-array comparison fix in #35747. That fix changes the result of comparisons such as `[] = [2]`. Upgrading the executable alone can leave historical generated values, index entries and rows admitted under the old CHECK semantics in place.

With DDL paused, run once per tenant using a metadata reader with visibility into every target database. The script requires Python 3 and PyMySQL. It prompts for the password. Omit `--database` to inventory visible user databases.

```sh
python3 test/upgrade/json_array_preflight.py --host localhost --port 6001 \
  --user 'tenant#admin' --database orders > candidates.jsonl
```

The script enumerates base tables and issues one SHOW CREATE TABLE per table. It reads no application rows and makes no changes. Keep the output private as it contains full table definitions. Check for a successful exit and the completion message. A failed run may leave partial output. Check the reader's coverage independently, especially when the output is empty.

Each JSON line contains the schema, table and DDL including keys. The list deliberately includes unrelated generated columns and CHECK expressions. Inspect comparisons between JSON values, including casts, nested expressions and dependencies through other columns. Do not rely on a search for the literal `[]`. Both STORED and VIRTUAL columns can retain historical results on 4.2.

On a restored copy running the candidate build, compare generated values with a fresh evaluation of their expressions, recheck CHECK predicates against original columns and compare indexed lookups with full scans. Resolve any uniqueness collisions and CHECK violations before scheduling changes. Plan recomputation and index rebuilds only for confirmed dependencies, with a backup and a write pause. Verify again after restart. The inventory does not authorize rewriting data.
