# Review JSON comparisons before a 4.2 upgrade

Use this inventory when moving to a build containing the empty-array comparison fix in #35747. That fix changes the result of comparisons such as `[] = [2]`. Upgrading the executable alone can leave historical generated values, index entries and rows admitted under the old CHECK semantics in place.

With DDL paused, run once per tenant using a metadata reader with visibility into every target database. The script requires Python 3 and PyMySQL. It prompts for the password. Omit `--database` to inventory visible user databases.

```sh
python3 test/upgrade/json_array_preflight.py --host localhost --port 6001 \
  --user 'tenant#admin' --database orders > candidates.jsonl
```

The script enumerates base tables and issues one SHOW CREATE TABLE per table. It reads no application rows and makes no changes. Keep the output private as it contains full table definitions. Check for a successful exit and the completion message. Check the reader's coverage independently, especially when the output is empty.

If SHOW CREATE fails for one table (for example, a legacy ANY column from #35759), the script reports that table on standard error and continues scanning other visible tables. The final exit status is nonzero if any table was skipped or no base tables were visible. Connection loss and enumeration errors can stop the scan immediately. Treat all failed runs as incomplete, even if the JSON Lines file contains candidates. Investigate each skipped object, restore visibility or migrate the damaged table on a verified copy, then repeat the full inventory before signing off.

Each JSON line contains the schema, table and DDL including keys. The list deliberately includes unrelated generated columns and CHECK expressions. Inspect comparisons between JSON values, including casts, nested expressions and dependencies through other columns. Do not rely on a search for the literal `[]`. Both STORED and VIRTUAL columns can retain historical results on 4.2.

On a restored copy running the candidate build, compare generated values with a fresh evaluation of their expressions, recheck CHECK predicates against original columns and compare indexed lookups with full scans. Resolve any uniqueness collisions and CHECK violations before scheduling changes. Plan recomputation and index rebuilds only for confirmed dependencies, with a backup and a write pause. Verify again after restart. The inventory does not authorize rewriting data.

## JSON values compared with SQL numbers (#35739)

Run the same inventory before installing the numeric comparison fix, even if you already checked for empty arrays. Review CHECK constraints and generated columns that compare a JSON value with an integer, decimal or floating-point expression. Include comparisons using `JSON_EXTRACT` and `->`. Also review application range predicates on mixed JSON types. For example, `JSON_EXTRACT(doc, '$.a') >= 1` can match JSON booleans and strings as well as numbers.

**Before enabling writes**, test affected tables on a restored copy with all CNs upgraded. Existing definitions can retain an implicit integer cast even for new writes. For example, an old CHECK on `JSON_EXTRACT(doc, '$.a') = 1` can still accept `{"a":1.5}`, while a freshly created CHECK rejects it. Identical SHOW CREATE output does not guarantee identical bound expressions.

Recheck the original columns with a fresh predicate. For the example above, the following query identifies violations while leaving SQL NULL out of the result.

```sql
SELECT id, doc FROM t WHERE NOT (JSON_EXTRACT(doc, '$.a') = 1);
```

Resolve violations before re-creating affected definitions. Test with a fresh table created from reviewed SQL on the upgraded build. Copy only source columns so generated values and dependent indexes are recomputed. Check existing rows and new writes against fresh evaluations. Updating rows under the old definition alone can reproduce the old result.

**While rollback is required**, defer DDL that creates or rebinds affected expressions. New definitions can persist function IDs unknown to older CNs. An older binary may start and read the table but reject inserts with error 20301 (`function overload id not found`). If such DDL has run, qualify a compatible restore or schema migration on a copy before switching binaries back. Do not run mixed-version distributed plans that use the new expressions.
