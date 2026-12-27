# Design and implement bounded Arrow query results, checked casts and stream cleanup

## Parent Issue

https://github.com/matrixorigin/matrixone/issues/30049

Tracking sub-feature: https://github.com/matrixorigin/matrixone/issues/30053

## Detail of Subtask

Provide `client.analytics.query(sql, params=None, schema=None, batch_size=65536, network_timeout=None)` returning a context-managed Arrow RecordBatch iterator.

## Design document

### Connection and result lifecycle

Acquire a SQLAlchemy raw connection, use `driver_connection` (with the older 1.4 fallback), and create a PyMySQL SSCursor. This is real unbuffered retrieval rather than a buffered cursor with client-side slicing. Execute caller SQL with DBAPI-bound parameters and fetch at most `batch_size` rows per batch.

Temporarily use UTC and strict SQL mode. Full exhaustion restores settings and returns a healthy connection. Early close, cast/read failure or unread rows invalidate the connection rather than draining the entire result. Context exit is required for abandoned streams. This releases client resources; it is not a server-side KILL/cancellation contract.

### Type metadata and checked conversion

Derive the source Arrow schema from MySQL field metadata, not the first row, so empty/all-NULL results retain types. Handle integer sign/width, Decimal precision/scale, boolean, float, date/timestamp and binary versus text. SQL TIME defaults to Arrow duration in microseconds to preserve negative and >24-hour values. Reject duplicate output names (callers should alias them) and unsupported protocol types.

Build each column in its protocol-derived type before applying an explicit schema.
Queries and upload staging share the checked conversions. Check float narrowing
and timestamp-to-date casts for information loss.

SQL TIME arrives as a microsecond duration. For an Arrow clock field, view
that duration as `time64(us)` and safely rescale to the requested unit. Raw
integer inputs use the declared clock unit. Reject fractional numeric sources,
out-of-day clocks and `date64` values that do not represent whole days.

Reject boolean values outside 0/1; boolean-to-integer conversion remains lossless.

Resolve dictionary value types and extension storage types before checking
the column, including nested combinations. Uploads normalize the checked
values to the wire schema. Queries encode them per batch, preserving field
metadata, nullability, dictionary index type and the ordered flag. Equal
converted values share an index. Reject a batch if its indices do not fit.

For a floating-point target, compare integer conversions in the source
integer type. Check decimals and finite ASCII numeric text against the
exact binary64 value before narrowing. Casting back to the original decimal
scale could hide rounding. For a decimal target, validate the actual values
against its precision and scale. Use exact decimal arithmetic when Arrow
cannot prove a lossless rescale. Both stream APIs reject the first inexact
batch and release the connection. Earlier batches remain valid. Inferred
DECIMAL results stay decimal.

### Timeouts and bounds

`network_timeout` is a positive finite read/write inactivity timeout, defaulting to `Client.query_timeout`; it is not a whole-query deadline. Restore overridden socket timeouts on normal exhaustion. The synchronous Client must pass its existing connect/read/write timeout options to PyMySQL.

Iteration bounds row count per batch, not bytes per cell. `to_arrow()` intentionally materializes the remaining result. Transport remains MySQL row protocol converted to Arrow; neither zero-copy result transport nor Flight is claimed.

### Acceptance criteria

Preserve declared/protocol scalar types and NULLs, reject requested lossy conversions, retain bounded batches on large results, and release pool capacity after exhaustion, early close, type errors, stalled networks and server crashes.

## Test cases

| ID | Input/action | Required result | Automated coverage |
|---|---|---|---|
| S01 | Empty/all-NULL result and exact explicit schema | Stable metadata-derived types and correct NULLs | `test_empty_parquet_and_explicit_all_null`, `test_all_null_explicit_schema` |
| S02 | Negative/>24-hour TIME and boolean columns; boolean-to-integer schema | Preserve duration and lossless bool/int contract | `test_protocol_time_duration_and_boolean`, `test_boolean_to_integer_is_lossless` |
| S03 | Fractional float to integer; narrow float; timestamp/date or timestamp-unit loss | Explicit conversion error with no leaked connection | `test_explicit_result_schema_cannot_silently_truncate`, `test_result_conversion_failure_releases_connection` |
| S04 | Read first batch then exit; repeat early close 160 times | No drain of all results, FD/connection counts remain bounded | `test_early_close_and_bound_batch`, `test_repeated_partial_result_no_fd_leak` |
| S05 | Single-connection pool, retain a stream then attempt another | Expected exhaustion; reuse succeeds after close | `test_small_pool_exhaustion_recovers` |
| S06 | Actual packet proxy stalls result delivery with 250 ms timeout | Timeout, zero checked-out connections and successful subsequent query | `test_stalled_network_times_out_and_releases_pool` |
| S07 | Consume 1,000,000 rows with 256-byte payload under +128 MiB address-space cap | Exact count/checksum; successful streamed read while buffered control hits memory/error deadline | `run_soak.py` constrained-memory workers |
| S08 | Kill server after first streamed batch, then restart | Interrupted read error, released connection, complete persistent source data after restart | `run_chaos.py` (`streaming`) |
| S09 | SQLAlchemy 1.4.54/2.1.4 and PyArrow 18.0/18.1/21 | Compatibility matrix passes without skips | Full `tests/analytics` matrix |
| S10 | Two-second TIME to seconds/milliseconds/microseconds/nanoseconds; default Parquet `time32(ms)`; fractional narrowing | Correct units and NULLs; lossy narrowing closes the stream and allows pool reuse | `test_time_units.py` offline and native cases |
| S11 | DECIMAL to float32 and float64, including large scales, integer boundaries and overflow | Preserve exact values and NULLs and reject rounding | `test_decimal_result_rejects_inexact_float`, `test_decimal_result_preserves_exact_float_regardless_of_scale`, `test_decimal_result_float32_range` |
| S12 | Plain, dictionary and extension fields, including a later inexact batch | Enforce the same value checks, preserve metadata and release the connection on failure | `test_extension_result_checks_storage_values`, `test_inexact_decimal_closes_async_stream_after_exact_batch` |
| S13 | Integer and text to floats, large decimal rescaling | Accept exactly representable values and reject rounding or overflow | `test_exact_numeric_result_preserves_value_or_fails`, `test_decimal_result_rescales_large_values_in_both_directions` |
| S14 | Numeric inputs for time and date fields | Preserve integer units and reject invalid clock or date storage before delivery | `test_temporal_result_preserves_integer_units_and_valid_dates`, `test_temporal_result_rejects_loss_and_invalid_storage` |
| S15 | Dictionary index at its capacity | Count distinct converted values per batch and reject overflow | `test_dictionary_result_index_limit_counts_distinct_converted_values` |

## Implementation and validation

Implementation: https://github.com/matrixorigin/matrixone/pull/30054

Design decision: **accepted for implementation**, review `PR30054-DESIGN-2026-10-25` by `gpt-6.1-sol` with `xhigh` reasoning. This approval covers the four analytics designs together; implementation acceptance remains subject to their validation criteria. The PR must link the exact committed design revision. Shared alternatives, budgets, security and delivery decisions are in [the reviewed contract](analytics-file-lifecycle.md#reviewed-design-and-delivery-contract).

Use benchmark_analytics.py and run_soak.py to measure workload-specific memory; no universal RSS or elapsed-time bound is promised.
