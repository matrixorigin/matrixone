# Reusing SQL/PGQ plans in the session cache

Revision 2, 2026-12-13. Follow-up to MatrixOne #28174.

## Scope and invariant

A repeated text SELECT over GRAPH_TABLE should have the same data, errors,
column metadata and access checks as a new bind at the executing transaction's
snapshot. Repeated requests currently pay to parse the graph declaration,
bind the pattern and optimize its joins on every execution. Sharing the
ordinary statement cache can avoid that work. Validating only the joins
would miss changes to the graph or to tables outside the pattern.

This change covers direct, current-catalog SELECTs. Keep prepared statement
templates and runtime specializations, graph DDL, DML, view paths, historical
graph bindings and rewrites on their existing conservative paths. No changes
to SQL, protocol, storage, grants, or configuration are required.

## Dependency and execution rules

1. The graph binder already resolves the persistent graph and each declared
   vertex and edge table. Record those resolutions in the query's existing
   catalog dependencies before optimization, using the same object IDs,
   database IDs, schema versions and snapshots that validate ordinary tables.
   Graph declarations are immutable for the lifetime of a graph relation.
   DROP followed by CREATE allocates a different relation ID, even with the
   same graph name and base tables. Any future in-place graph edit must
   advance the catalog version or disable this reuse.
2. Keep the privilege list separate. SELECT is checked for the graph and
   matched tables, including scans eliminated by rewrites. Validating the
   declaration also requires tables a pattern never visits. Grant checks
   continue on every execution. A missing dependency proof is a cache miss.
3. Use the connection's existing bounded LRU and statement generation.
   Check the effective database and resolve catalog dependencies within the
   executing transaction, using the existing validation and invalidation path
   before compilation. IDs, versions and namespace must still match. A
   temporary shadow must never redirect a graph scan. Rebinding resolves the
   persistent relation. Keep session isolation, protocol checks, optimizer
   statistics invalidation and execution-dependent restrictions in force.
4. On drift, invalidate the stale generation, reparse and bind against the
   current catalog. On cancellation, lookup failure or authorization failure,
   return the error or rebind without executing a stale generation. A compile
   retry must meet the same admission checks before publication. Ownership of
   borrowed syntax trees, eviction, session reset and shutdown stays with the
   existing cache. No background work or cross-session state is added.

## Start keys in shortest-path aggregates

An `ANY SHORTEST` plan can omit a second scan of the start table and
still depend on that table. Both the zero-hop and first-hop anchors read
the start vertex. Recursion copies its complete primary key unchanged.
When every key column is non-null and SQL equality identifies exactly one
row, joining the key back to the same table can only recover that vertex.

For example, a nonlocking aggregate over a single unfiltered search can
count distinct start keys directly from the search result. The planner
requires one branch, a single occurrence of the start variable and no
start properties outside the key. A locking read still needs the scan as
a lock target. Returning the key directly can expose column metadata that
the recursive result lacks. The destination join still rejects dangling
edges.

The anchor retains the dependency and access check on the start table.
A cached plan must still pass the catalog and privilege checks above
before it can reuse the key.

## Cost, alternatives and verification

Reusing just the parsed declaration would still resolve and optimize the join
on every execution. Reusing a plan based only on surviving scans misses a
replaced graph and changes to unused labels. A second cache would duplicate
eviction and invalidation. Use the existing per-plan object references and
deduplicate lookups by catalog identity within one validation. Additional
retained references and lookups scale with distinct declared relations, per
entry in the existing session limit of 100. No row-level work is added.
A restart or rollback discards session plans. Existing EXPLAIN and error paths
remain available. Reverting ordinary admission restores unconditional binding.

Test dependency capture, copy and cache admission with typed plans. Vary a
single identity or version at a time. Exercise repeat execution, cross-session
graph replacement, changes to an unused declared table, revocation, temporary
shadowing and transaction visibility over SQL. Verify prepared statements
retain their fallback. Compare matched rows, plan shape and latency using
the same self-loop fixtures. Require an observed hit for an unchanged query,
a miss for stale metadata, and unchanged results. Report the measured cost
against direct SQL, including misses of the 10% latency target.
