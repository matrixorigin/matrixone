# LogService fault control for isolated nightly runs

Status: the PR author reports misuxi approved this design outside GitHub, as
recorded in [the PR discussion](https://github.com/matrixorigin/matrixone/pull/33846#issuecomment-7577600236).
GitHub review requirements still apply; the nightly lane is not ready to enable.

Owner: `jiangxinmeng1` owns the MatrixOne implementation and the nightly
workflow integration. `@LeftHandCold` and `@XuPeng-SH` are the LogService code
owners and design decision reviewers. The nightly lane is tracked in
[`mo-nightly-regression#1994`](https://github.com/matrixorigin/mo-nightly-regression/pull/1994);
its workflow owner (`jiangxinmeng1`) must accept the artifact and network
isolation gates below
before that lane is enabled.

Owning issue: [`matrixone#33189`](https://github.com/matrixorigin/matrixone/issues/33189).
Implementation: [`matrixone#33846`](https://github.com/matrixorigin/matrixone/pull/33846).

## Problem and invariant

The nightly SQL harness can inject CN and TN faults but cannot target a
LogStore. It therefore cannot reliably exercise reply loss, pre-commit failure,
or quorum loss through the same SQL-driven cluster test. The test needs a way to
select LogStores, trigger one-shot faults, and verify that each fault was hit.

The safety invariant is that a release `mo-service` cannot execute a
state-changing LogService fault-control RPC, even if a configuration file sets
`enable-fault-injection = true`. A tagged test binary may execute it only in an
ephemeral, network-isolated cluster where the runtime flag is enabled. No
release image or shared test cluster may contain that tagged binary.

Success means the ordinary build rejects `FAULT_INJECT` and all LogService
fault hooks are inert; the tagged build can run bounded one-shot faults in the
isolated nightly lane; and the nightly run records the image digest, source
revision, fault hits, final data ledger, and cleanup outcome.

## Decision and alternatives

The current CN/TN-only `fault_inject()` surface cannot reach a LogStore. Adding
an internal `LOG` target reuses SQL admission and HAKeeper discovery. The CN
sends a bounded request to each selected LogStore; the LogStore owns its local
fault map and the decision to reject or execute the request. Keeping only a
runtime flag would leave the state-changing receiver in release binaries and
would require new receiving-service authentication. Compiling the receiver and
hooks only with `mo_nightly_fault_injection` is the chosen release boundary.

This is a test capability, not a supported operator API. The wire method is
reserved for a test build. No catalog or durable state changes. The fault map
is process-local and disappears when its LogStore process exits.

## Control and failure flow

1. Existing `fault_inject()` SQL admission permits the sys `moadmin` caller.
   The `LOG` target resolves LogStore UUIDs and service addresses from
   HAKeeper cluster details. An explicit UUID set limits the fanout; the empty
   set selects the discovered stores in stable UUID order.
2. The CN sends each control RPC with a five-second per-store deadline and a
   ten-second overall deadline. Each destination has its own result slot, so
   one unreachable LogStore does not prevent requests to the others. The
   response records per-store errors instead of claiming a global success.
3. The default build has a separate `!mo_nightly_fault_injection` receiver that
   always returns `NotSupported`; its reply-loss and pre-commit hooks return
   false. Setting the runtime flag cannot change those compile-time facts.
4. The tagged receiver checks `enable-fault-injection` before changing the
   process-local fault map. Fault hooks check that flag and the fault-map
   status, honor RPC cancellation, and log actual reply-loss hits. A process
   restart clears all injected state.
5. The test records fault-point hit counts and compares the TN's final table
   with an external ledger after restart. A missing hit, late hit, mismatched
   ledger, unexpected process restart, or cleanup failure fails the lane.

The tagged receiver has no authenticated caller identity at its own RPC
boundary. Its security boundary is therefore the isolated test network, not
the SQL privilege check alone. Do not deploy the tagged binary in a shared or
production network. If that deployment is ever required, add and review
receiving-service authorization first.

## Build and release separation

The release and ordinary CI build use the Makefile's empty `BUILD_TAGS` value.
They compile `fault_inject_default.go`; `FAULT_INJECT` remains rejected. The
nightly lane must build a **separate immutable test image** from the exact
MatrixOne revision with `BUILD_TAGS=mo_nightly_fault_injection`, publish it
under a test-only image name or digest, and record the tag and digest in its
evidence. The lane must check the embedded Go build information with
`go version -m` for `mo_nightly_fault_injection` and compare the image's source
revision with the requested MatrixOne commit before starting any LogStore.
Release promotion must consume only the ordinary image; it must not copy,
retag, or promote the test image. The lane must refuse an image without that
build-tag proof and must run on an ephemeral private network with no external
LogStore RPC ingress. Cleanup must remove the cluster and fault state even
after assertion failure.

The current draft of `mo-nightly-regression#1994` still uses the ordinary
`build-image` output for the LogService lane. That does **not** satisfy this
artifact gate. Keep the lane draft/disabled until its owner provides a separate
tagged image path and an enforced image-identity check. This MatrixOne PR does
not enable a scheduled nightly job or change release image construction.

## Validation and approval

- Default and tagged build tests must prove opposite receiver behavior with
  the same runtime flag. Default hooks must remain inert; tagged hooks must
  consume one-shot faults and honor cancellation.
- The ordinary client retry test must observe entry into backoff before
  canceling, then prove prompt termination. Run it under the race detector.
- The tagged five-container lane must prove pre-commit failure, committed
  reply loss, heartbeat/replay hits, TN restart reconciliation, final ledger,
  and teardown. These observations were exercised on an isolated remote test
  cluster, but do not establish the scheduled image boundary above.
- The PR author has recorded misuxi's off-GitHub design approval on
  `matrixone#33846`. This is an author-reported decision, not a GitHub review
  by misuxi; repository review requirements still apply. Before the scheduled
  lane is enabled, the nightly workflow owner must implement and review the
  separate-image and network gates in `mo-nightly-regression#1994`.

The tradeoff is maintaining a test-only build variant and an extra control
protocol. The accepted constraint is that the variant is never promoted as a
release artifact. A runtime-only flag was rejected because it leaves the
control receiver executable in a release binary.
