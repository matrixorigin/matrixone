# SQL declarations and regression fixtures

## Ownership

A system variable has one SQL name. The key in the frontend registry owns it. Conversion
depends on the value domain, including signed bounds, sentinel values, enum
ordering and SET bit positions. Copying the spelling into a validator has
already given five validators the name of a different variable. Scope, runtime
mutability, hint support, the Go type of a default and session callbacks remain
properties of the definition. Aliases have separate keys and retain the
existing canonical storage key. Reject duplicate definitions before serving
requests. Keep lookups and SET free of registry construction.

A function family owns its ID, layout, flags, checker and ordered execution
slots. Keep the outer declaration static. Wrapping the entire slot list in a
factory moves its backing arrays to the heap at initialization. Preserve explicit persisted ordinals, argument order, result
metadata and evaluator lifetime. The registry compatibility check must still
see each individual slot when a declaration uses a constructor. Reuse an
implementation only when it has the same type, conversion, NULL, error and
resource semantics. Keep exceptional rules next to their domain. Avoid
reflection, dynamic lookup and per-row allocation for dispatch.

The exported Go function JsonLength uses the SQL evaluator at ID 452, slot 0.
It parses a non-NULL document before checking a nullable path. Direct callers
now receive the SQL parser error for malformed JSON even when the path is NULL.
SQL callers retain the same evaluation order.

## Tests

A test owns the scenario, inputs and expected result. Share setup and mechanical
checks at the nearest common owner. The caller supplies the active subtest,
SQL context, connection or optimizer. Keep different connection options,
catalog barriers, transaction boundaries, cancellation points and cleanup
order explicit. A helper must release resources it acquired on a failed setup
and leave borrowed resources alone. A statement error, a scan error, an empty
result and a NULL cell require distinct checks.

Keep independent expected values, typed errors, plan shape, metadata, allocator
and post-failure assertions. A helper computing the expected result with the
implementation under test would hide regressions. Keep named cases separately
selectable. Keep source fixtures for historical formats with their provenance.

## Checking changes

Compare registration metadata, typed defaults and affected SQL contracts with
the parent revision. Verify representative invalid values and deliberately
change a slot or expected result to check detection. Compare test inventories
and run affected suites with the race detector. Exercise real SQL with the
same session settings and compare rows, metadata and failures. Measure costs
separately from instrumented test runs. Check startup allocations, pool
misses and steady-state use independently. These boundaries need no data rewrite.
Reverting a declaration also restores its reader and checks in the same change.
