# RPC backend factory timeout diagnostics

Related incident: https://github.com/matrixorigin/matrixone/issues/34225

`auto-create backend timed out` describes a backend creation budget, not
necessarily a failed TCP dial. This instrumentation observes the asynchronous
create-state factory path without changing its deadline, retry policy, pool
publication, returned errors, or SQL behavior. The existing synchronous factory
path and subsequent reconnects are not separately instrumented by this change.

## Log fields

The existing timeout event gains `create_id`, `create_stage`, `stage_elapsed`,
`connect_attempts`, `create_total_elapsed`, and cumulative `create_*_elapsed`
durations. `create_id` is process-local: correlate it with source CN pod UID and
process start time, never across different CNs or restarts.

| Stage | Boundary observed |
| --- | --- |
| queue | State allocation until factory worker starts; includes scheduling/queue delay |
| initialize | Factory entry and backend/session allocation until the first connection cleanup |
| close_connection | Closing the previous/initial session before Connect |
| connect | The goetty Connect call and immediately following bookkeeping |
| retry_backoff | Existing retry wait and loop bookkeeping before the next close/connect |
| read_loop | Starting/waking the reader, not processing all future reads |
| write_loop | Starting the writer task, not all future writes |
| finalize | Final backend initialization until factory return |
| complete | Factory has returned; initial-creation measurements are frozen |

Durations are local monotonic wall time. They include time when a goroutine is
not scheduled. A long Connect stage alone does **not** prove packet loss, a
TCP handshake timeout, or a remote CN defect. DNS/TCP/TLS are not separately
instrumented inside goetty. A custom factory that does not use RemoteBackend
remains in initialize and has zero connect attempts, rather than inventing a
network cause. Concurrent read-loop recovery during initial construction may
overlap stages; these are diagnostic boundaries, not a distributed trace.

`slow backend factory completed` records `factory_success` plus the same ID and
final durations after factory return if it took at least one second or a waiter
observed timeout. Publication and waiter wakeup happen before logging. This
captures late success as well as failure; success means factory success, not
that a previously timed-out SQL query succeeded. Timeout/completion events have
independent one-minute rate limits; a missing completion log is not proof the
factory never completed. The completion event does not log an exception body.

## On the next incident

1. Preserve the query error time in UTC, source/target CN identities, pod UIDs,
   process start times and deployed commit. Query a bounded five-minute log
   window around the first backend timeout, not only the later context-canceled
   message. Keep the existing backend peer field; do not record SQL/payloads.
2. Find the timeout stage and join a completion event by source process and
   `create_id`. Distinguish queue delay, local initialization/cleanup, actual
   Connect-call residence, retry backoff and task startup.
3. Inspect **both** CNs' CPU, heap and goroutine profiles in the same window.
   Use pod/UID selectors and confirm samples exist; an empty graph is not
   evidence of an idle CN. Correlate with pod CPU limits, CFS throttling,
   memory/GC, restarts and node pressure.
4. If Connect dominates, examine target listener availability, pod-network
   errors/drops and connection-failure counters. Node-level retransmit counters
   do not conclusively describe pod-network sockets. Packet/eBPF tracing is
   deliberately not enabled by this patch and requires separate scoped review.
5. If goroutines point at lock/channel waits, obtain block/mutex profiles only
   when runtime sampling is actually enabled. Endpoint availability alone is
   insufficient. Keep uncertainty explicit if the relevant sample is absent.

## Collection and rollout boundaries

JHB's external Alloy collector is maintained in cloudsigma-gitops. It samples
CPU for 14 seconds every 15 seconds and heap/goroutine every 60 seconds, with
namespace-scoped pod discovery. No forced GC, trace, command-line, SQL or
credential capture is required. Collection has non-zero overhead; compare
resource use before/after enabling it and avoid concurrent CPU profilers.

This patch must be reviewed, built and deployed before these fields appear in
CN logs. Installing an external collector does not update the MO binary. Do not
silently replace the running image or restart existing tests to activate it.

Current JHB CNs did not have runtime block/mutex sampling enabled. The existing
startup flags `-block-profile-rate` and `-mutex-profile-fraction` can enable
sampling in a separately approved rolling release. Start with bounded sampling
(for example 1,000,000 ns block rate and mutex fraction 100), measure overhead,
and enable the matching Alloy profile types. These are not hot configuration
changes; this patch does not enable them on running CNs.

## Regression checks

Tests cover stage accounting, retries, concurrent snapshots, completion freeze,
coalesced timeout logs, a real local Unix-socket connection, and pairing a late
successful factory with its timeout without relaxing the deadline. A benchmark
measures bookkeeping allocation/time only, not production profiling overhead.

```sh
go test ./pkg/common/morpc -count=1
go test -race ./pkg/common/morpc -run 'TestBackendCreateDiagnostics|TestAutoCreateDeadlineRejectsLateSuccessfulBackend' -count=3
go test ./pkg/common/morpc -run '^$' -bench '^BenchmarkBackendCreateDiagnostics$' -benchtime=1s
```
