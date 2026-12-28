# Race UT execution and resource ownership

The current execution owners are the [Make entrypoint](../../Makefile),
[runner](../../optools/run_ut.sh), [tool helpers](../../optools/ut_tools.bash)
and [process/report helpers](../../optools/ut_process.bash). They preserve the
selected test inventory while bounding process lifetimes and resource admission.
The [CI caller](../../.github/workflows/entrypoint.yaml) uses one runner with
`ut_parallel: 8` and `ut_sharded: false`. Optional shard selection is a diagnostic
interface, not permission to introduce additional concurrent CI runners.

## Configuration and execution budgets

Direct script invocation, Make defaults and the CI profile are different:

| Configuration without further overrides | Direct script | Make defaults | Current Linux CI profile |
| --- | --- | --- | --- |
| `UT_PARALLEL` | 1 | 1 | 8 from the caller |
| `UT_ISSUES_BATCHES` | 1 | 8 | 8 |
| `UT_ISSUES_BATCH_PARALLEL` | 1 | 2 | 4 |
| `UT_EMBEDDED_BATCHES` | 1 | 4 | 4 |
| `UT_EMBEDDED_PACKAGE_PARALLEL` | 1 | 2 | 4 |
| `UT_PREBUILD_EMBEDDED` | 1 | 0 | 0 |
| `PLAN_RACE_PARALLEL` | 1 | 1 | 2 |
| `PLAN_RACE_SHARDS` | process count | process count | 2 |
| `PLAN_TEST_PARALLEL` | 3 | 3 | 3 |
| implicit heavy/plan task budget | 3 | 3 | 4 for the measured profile below |

The Make formulas select four issues/embedded processes only for Linux with at
least eight requested global tasks; smaller budgets and other platforms retain
two in the eight-batch pool. One/four issues batches retain the serial default.
Changing the issues profile can also change the default embedded/prebuild policy.
Explicit overrides remain supported and validated by their existing owners.
`UT_PARALLEL` is not a universal cap on every independently configured pool.

Other controls retain separate responsibilities:

- Light tasks default to eight, capped by `UT_PARALLEL`; concurrent light links
  default to three. These are task/link admission limits, not a memory cap.
- `UT_OVERLAP_LIGHT=0` keeps the rejected light/issues overlap opt-in.
  `UT_OVERLAP_PLAN=1` reuses released capacity in the existing heavy/plan wave.
- The engine phase uses up to six shards, capped by global and explicit heavy
  limits, before the subsequent heavy/plan wave. Direct plan process parallelism
  defaults to one; Make selects two for Linux with exactly eight global tasks.
  Audited plan subtests have a separate ceiling of three.
- `UT_TIMEOUT` defaults to 15 minutes. `UT_HARD_TIMEOUT` defaults to `120m` for
  the whole runner lifecycle. A larger outer budget does not reset a package's
  execution deadline.

## Measured Linux heavy/plan profile

The implicit heavy/plan budget is four only when all of these existing settings
match the measured profile: normalized Linux platform, `UT_PARALLEL=8`,
`UT_OVERLAP_PLAN=1`, `PLAN_RACE_PARALLEL=2` and `PLAN_RACE_SHARDS=2`.
Every other profile keeps three. An explicit `HEAVY_RACE_PARALLEL` retains its
existing validation and precedence. This selects an existing admission limit;
it adds no runner, dispatcher, owner, process pool, test selection or retry.
The two plan processes still reserve two slots, leaving two Go resource-heavy
tasks instead of one. Go's task admission is not an OS-thread or memory limit;
the CI envelope remains eight CPUs, 16 GiB and one runner.

Resolve this fallback only after the existing engine cap checks the **explicit**
heavy override. With no override the engine therefore still uses six shards.
Setting an explicit value of four instead caps the engine at four; setting
three caps it at three. These diagnostic modes must not be confused with the
implicit profile or credited as engine improvements. The displayed heavy budget
must use the same profile selection as the actual dispatch.

The local comparison used the same candidate Go source, existing 50 float/session
scenarios, two plan processes, three parallel children per plan process, complete
resource-heavy scope and prepared caches. Each arm ran in an eight-CPU, 16-GiB,
no-swap cgroup after the previous arm drained. The measured critical path starts
when the two owners are launched and ends when the later owner finishes:

| Prepared candidate-source arm | Existing budget 3 | Diagnostic budget 4 |
| --- | ---: | ---: |
| Resource-heavy wall | 331 s | 220 s |
| Plan wall, including preparation | 196 s | 242 s |
| Joined heavy/plan critical path | 331 s | 242 s |
| Plan build/discovery within that path | 6 s | 37 s |
| Wave CPU time | 797.10 s | 890.93 s |
| Scope lifetime memory peak | 7.27 GiB | 5.56 GiB |
| Wave sampled anonymous-memory maximum | 6.37 GiB | 4.77 GiB |
| Cgroup max/OOM/kill events | 0 / 0 / 0 | 0 / 0 / 0 |

A preceding budget-four arm also completed at 262 s. The prepared comparison
reduces the joined path by 89 s (26.9%) while using about 12% more wave CPU time.
Compilation contention is included: the slower plan owner under four slots
cannot be hidden by adding package elapsed values or considering only the
resource-heavy saving. Scope page-cache charging differs between sequential
runs, so the peak ratio is not a claimed memory saving. The old-plan first arm's
526 s also includes different source and preparation state; it is not the
isolated scheduling benefit. Checkout, native preparation, engine work and
reporting remain outside this phase comparison.

All 8,746 selected roots and 42,412 root/subtest start and terminal nodes match
exactly between the prepared candidate arms, including the same nine existing
root skips and no new skips, duplicate execution or failures.
The new protocol-scope regression is the only addition relative to the old
planner source. Every original SQL/data/result/error/cleanup oracle is retained;
see the [behavior map](ci-test-cost-coverage.md). The canonical report validator
and analyzer passed, all groups drained, and all four diagnostic scopes exited.
Fixture audit retains the distinct backup/TAE workspace modules and existing
optional Minio prerequisite; no fixture is disabled to obtain this result.

Selection, package deadline, cancellation/drain, uncertain completion, failure
precedence and report transfer keep their existing owners and contracts below.
Exercise the real dispatch for the selected profile, non-Linux/smaller/serial
profiles, explicit overrides, engine/heavy/plan failures and undrained helpers.
A full CI run must still confirm the complete job wall and cold-runner resource
behavior; local phase timings do not establish the one-hour target. Revert this
profile selection for an exact scheduling rollback. An explicit heavy value of
three restores one resource slot with two plan processes, but also retains its
existing engine-three cap.

## Package and runnable-root selection

The runner uses `go list -find` for the package inventory and file lookups.
One race graph supplies both embedded owners and PR impact. Go reports
internal and external test imports on the original packages. A second
`go list -deps` resolves any missing imports together without adding test
targets or following their tests. This avoids constructing a synthetic
test main and recompiled variants for every package during discovery.
Failure to resolve this required graph stops the run. Group precedence and
the shard-stage map must form a
complete, disjoint partition, including special HNSW, engine and plan owners.
HNSW finishes its native-worker work before another race wave is admitted.

### Incremental pull requests

By default (`UT_INCREMENTAL=auto`), an unsharded PR targeting `main` runs
only affected packages. The runner verifies the checked-out PR head and
reuses the touched-test merge base. The [selector](../../optools/ut_impact.py)
maps the committed diff to active Go files under the runner's build tags.

- For test-only changes, query the changed directories first. All selected
  whole packages are touched, so no package bucket calculation is needed.
  If they use an embedded cluster, load the full inventory for root rotation.
  Production changes select transitive importers in both normal
  and race builds. Internal and external test imports select their owner
  and stop there. Its production consumers do not depend on its tests.
- The runner intersects the complete stage partition with this set and
  validates the result before warming or compiling selected tests. The log
  records discovery checkpoints and counts. `ut-report/ut-packages.txt` lists the
  selected packages, including compile-only packages.
- Missing history, dirty Go inputs, deleted files, build constraint changes,
  unknown inputs, unavailable plain graphs and empty selections keep the full
  suite. A broken partition cannot expand a partial cluster inventory into
  a full run. It fails before execution. Nightly full runs exercise runtime-only
  relationships outside the static import graph.

Use `UT_INCREMENTAL=0 make ut` to force the original suite. For a local
committed change use `UT_INCREMENTAL=1 UT_RACE_TOUCHED_BASE=origin/main make ut`.
Explicit shards, full race, nightly runs and standalone touched-test patches
keep their original scopes. Coverage runs independently.

Go reuses its build and module caches. Direct test commands use `-count=1`
and prebuilt binaries execute afresh. No test result or impact plan is
shared across runs. When the entire light wave fits in the link budget,
the runner avoids wrapping compiler invocations with the link gate.

A standalone PR invocation defers native preparation to the runner. On CPU,
an accepted incremental plan builds native dependencies for nonstandard Cgo
or purego consumers. It runs the independent wrapper smoke test when its
target (`pkg/vectorindex/usearchex`) is affected. Full runs retain both checks,
including changes to native inputs, the wrapper and build scripts. Multi-goal
Make invocations keep the shared CGo prerequisite. The runner only prepares
Python UDF dependencies for an incremental set containing the adapter or
upgrade tests. CI setup outside the runner is separate.

For batching, the compiled binary supplies the runnable inventory. Each selected
Test/Fuzz/Example root appears once; its subtests, fuzz seeds and internal stress
rounds remain with that root. Serial batches use contiguous partitioning;
audited parallel batches use measured root costs when available and otherwise
fall back to round-robin. Roots missing from the profile are distributed across
the batches. Unknown `TestMain` contracts and unsupported Go flags take the
ordinary execution path before roots execute.
SQL integration has an explicit cleanup-only `TestMain` audit; this is not an
inferred permission for arbitrary packages.

The package execution deadline is established after compilation and shared by
inventory and all its batches. Preparation fallback uses the remaining deadline,
not a fresh full timeout. Exhausted discovery or failed drainage cannot trigger
an unbounded fallback. Runtime failures never rerun completed roots.

## Embedded execution paths

With eligible prebuild enabled, compilation can overlap the exclusive issues
phase without starting another cluster. The runner later executes those exact
binaries in their package directories through its bounded `test2json` supervisor.
It validates published binaries, metadata and timeout configuration first.
Unavailable preparation falls back before any prebuilt test executes; runtime
failure does not rerun the complete scope.

The prebuilt package wave gives high-footprint packages exclusive admission;
newly discovered owners are conservatively high footprint until classified.
This package-wave policy is distinct from audited batching within one package.

Without successful prebuild, ordinary Go execution owns unaudited packages.
`UT_EMBEDDED_BATCHES=4` enables the audited package generations for `pkg/embed`,
DML, isolated issues and SQL integration. They reuse the same inventory,
deadline, bounded dispatcher and report protocol as issues batching. At a
four-process limit, `pkg/embed` uses eight generations; the other audited
packages use four. Execution scopes the two-core Go budget and cluster-admission
pool to its children; preparation and the caller retain their own budgets.

For the Linux eight-task, four-process profile, the ordinary embedded wave can
also prebuild its packages and share the existing dispatcher. An incremental
pool needs neither upgrade nor multi-CN. An audited batched owner can supply
the first inventory, and a pool of ordinary packages uses the existing
prebuilt dispatcher. Before linking, the incremental pool selects race roots
once from the complete inventory. An ordinary owner without selected race
roots only needs its plain binary. Batched owners retain their race binary
for test discovery. Invalid selection runs the pool entirely under race.
Unclassified owners run serially after the pool and keep whole-package
rotation. When neither a light
wave nor concurrent engine work is present, two concurrent builds each get
two compiler slots to warm both caches. Unsupported flags or preparation
failures fall back before tests start.

### Race detector scope: rotation

Race rotation uses the full source inventory before impact filtering.
Selected packages keep all their tests, with touched tests and the rotating
bucket under `-race`. Pruning packages does not rebalance buckets or add
unrelated binaries. Nightly runs put the entire suite under `-race`.

**Buckets.** [racyroots](../../optools/racyroots/main.go) splits a stage's
units into `UT_RACE_ROTATION` (default 16) fixed buckets. Profiled units
(`UT_RACE_COST_PROFILE` per root, `UT_LIGHT_COST_PROFILE` per package) are
spread longest-first, each into the bucket with the least cost so far, so
every bucket carries about 1/16 of the stage's profiled race cost and no
bucket collects the few very expensive units. An unprofiled unit goes to the
bucket an FNV-1a hash of its key picks. The partition depends only on
checked-in sources and profiles, never on the seed; `UT_RACE_ROTATION_SEED`
only picks the bucket, the same bucket index in every stage. The seed
defaults to `pr-<number>` from the GitHub event that started the run, else
the commit under test, else the UTC date. A PR keeps its bucket for its whole
life: neither a rerun nor a new push (an empty commit, an amend, a rebase)
changes which tests run under `-race`, so a race cannot be dodged by
retrying. `0` runs no rotated test under `-race`; `1` runs all of them.

**Touched tests always race.** On top of the bucket, the tests a pull
request touches run under `-race` on every run of that PR
(`UT_RACE_TOUCHED=1`, the default). run_ut.sh diffs `*_test.go` from the
merge base with the PR's base commit (from the GitHub event; a shallow
checkout fetches the base and deepens until the merge base resolves) and
passes the diff to `racyroots -touched`:

- a root is touched when its own lines changed, or when it reaches a changed
  declaration of the same package's test files (a helper, a helper's helper,
  a test table, a type, a method) through the names it mentions; names are
  matched without types, which can only add tests;
- a changed `TestMain` or `init` touches every root of the package; a new
  (or renamed) test file touches all its roots; deleted files and import-only
  edits touch nothing;
- a package run by `go test` (light, HNSW, resource-heavy) is touched when
  any of its test files changed, and races whole.

Only impact selection follows production imports across packages. The
touched-test rule itself stays within the test package. Editing a test can only add race coverage, so this cannot be
used to dodge the bucket. Outside a PR, `UT_RACE_TOUCHED_BASE` (a local ref
such as `upstream/main`) or `UT_RACE_TOUCHED_DIFF` (a ready unified diff)
supplies the change; without one, or when the merge base cannot be found,
only the bucket races.

**Units per stage (`UT_RACE_SCOPE=rotate`).**

| Stage | Unit | Without `-race` |
| --- | --- | --- |
| light, HNSW, resource-heavy, serial cluster owners | package | a second `go test` over the other packages (`go_test_race_rotated`) |
| engine | root | ordinary shards skip the selected roots and one race job runs them |
| plan | root | split the compiled inventory by instrumentation, then give each shard a disjoint run filter |
| embedded-cluster pool, issues included | root | ordinary batches skip the selected roots and the race binary runs them in one or more jobs |

The plan stage divides `PLAN_RACE_SHARDS` between the two binaries in
proportion to their runnable roots, rounding each nonempty share up.
It partitions a share further if a filter would exceed 120 KiB. This keeps
both a large selection and its complement below the Linux argument limit
without changing `PLAN_RACE_PARALLEL` or repeating a global skip filter.

The embedded pool keeps a small rotation in one race job. For packages
already split by the runner, larger selections use cost-balanced jobs up to
the original batch count. The largest original batch gives the target cost.
The embed package keeps its five groups for shared and private clusters.
Whole-package fallbacks and unusable profiles keep one race job. The worker
limit and set of roots selected by racyroots stay the same.

Packages rotate whole where `go test` runs them, so each is still compiled
once. Engine and plan rotate per root because each is too large to be one
unit of a balanced bucket. A failed build without `-race`, a racyroots
failure, unexpected racyroots output, `UT_RACE_SCOPE=all` and the unpooled
fallback layouts (issues outside the pool, batched embedded fallback) keep
everything under `-race`. The pool's cost profile stays measured under
`-race`; its jobs without it are ordered at `1/UT_NORACE_COST_DIVISOR` of
their profiled cost.

**Nightly (`UT_NIGHTLY=1`).** [ut-race-nightly](../../.github/workflows/ut-race-nightly.yaml)
runs the UT suite on main every day. A `schedule` or `workflow_dispatch`
event sets `UT_NIGHTLY=1`: `UT_RACE_SCOPE` defaults to `all`,
run_ut.sh doubles the per-package `UT_TIMEOUT` and Make doubles
`UT_HARD_TIMEOUT` to 240 minutes.

## Native preparation and temporary linking

Make owns its CGo prerequisite. Its invocation-local prepared indication is
accepted only after the existing native provenance check; direct invocation or
invalid provenance uses the authoritative preparation path. The CGo wrapper
smoke check remains separate. See [native artifact ownership](native_artifact_generation.md)
for generation identity, publication, accelerator and runtime-library contracts.

The Linux [link adapter](../../optools/ut_link_gate.sh) uses kernel `flock` slots
only for real linker invocations. Non-link tools and `-V=full` queries exec the
original tool unchanged, preserving Go's tool identity. The leased descriptor
survives exec and releases on linker exit, error or kill. The runner removes slot
files only after the owning groups drain. Waiting tools remain within Go's task
budget and the outer cancellation boundary.

Non-Linux hosts, missing `flock` or an existing external tool wrapper use the
conservative three-task fallback; an external wrapper is not silently replaced.
`UT_LINK_PARALLEL=0` explicitly disables the adapter. Invalid configuration or
unexpected locking/filesystem errors fail closed.

The race runner omits compiler DWARF by default. Ordinary Go test links already
discard it, and temporary prebuilt race binaries use `-ldflags=-w` explicitly.
Go runtime stack and race-report metadata remain available. Other caller
`GOFLAGS`, such as `-modcacherw`, leave the compact profile enabled. An explicit
`-gcflags` in the effective `GOFLAGS` selects the caller's compiler settings.
Set `UT_RACE_COMPILE_DWARF=1` to use the original compiler profile, for example
when testing an older cache producer.
Use a separate debug build for DWARF variable inspection.

The nightly builder warms race dependencies with the same compiler flag and
records it in `race_gcflags` in the cache manifest. Go validates build keys when
using the archives. Cache timing comparisons need matching producer and
consumer settings and must include acquisition and import.

## Cancellation, completion and report transfer

Command, child and watchdog ownership is published before pending TERM is
replayed. Cancellation stops admission, signals each owned process group,
escalates within the existing bounds and joins it before releasing artifacts.
A watchdog expiry remains failure even if the test catches TERM and exits zero.

Prebuilt helpers publish explicit completion only after ordinary return or
drained cancellation. The parent reconciles that acknowledgment with reaped
status and group drainage. Missing/inconsistent completion or failed drainage
returns terminal status `125`, retains diagnostics and forbids later admission.
An uncatchably dead helper is not proof that its independent child groups have
been reclaimed. Live lease files and report ownership cannot be discarded on
that assumption.

Report writers join before consumption. The consumer selects one authoritative
representation: the complete ready report or recoverable shard files. It writes
to a same-directory temporary file and publishes atomically. Interrupted or
failed transfer keeps recoverable sources rather than publishing a prefix or
deleting the only copy. Ordinary test failures remain visible in exit status and
JSON; formatting and diagnostic tools cannot turn them into success.

## Fixture and supporting state owners

Cluster admission spans the complete service lifecycle, including failed-start
rollback and cleanup. Process-local borrowing does not authorize a second
process outside the configured lease pool. Failed release retains ownership;
live lock files are not unlinked. Different topology, restart, configuration and
global-hook contracts remain isolated even when their tests share dependencies.

The canonical SQL integration fixture owns serial scenario entry, bounded SQL
teardown and final `TestMain` destruction. Dirty fixtures are disposed before
reuse. DML's `withCNDraining` requires authoritative transition/restoration:
an ambiguous write invalidates the fixture instead of racing a compensating
write. Restoration uses a fresh context and runs on return, Goexit or panic.
The engine fixture cancels and joins its notifier before dependent cleanup.

HAKeeper lookup remains the authority for scheduling and assertion projections.
Scheduling omits display configuration while retaining store/runtime state and
LOG WAL recovery status; retained maps/items are detached. State-only assertions
and complete public/full getters keep their distinct contracts. There is no
snapshot cache, new Raft command or reduced public state schema.

CDC's [watermark updater](../../pkg/cdc/watermark_updater.go) owns publication;
the queue worker alone owns batch scratch. ACK updates published progress under
the updater mutex without mutating that scratch. A guarded checkpoint can be a
durable no-op after ownership changes, so fresh reads/claims publish the durable
tuple rather than maximize it against optimistic cached writes. Map identity,
reader counts and publication revisions guard outstanding reads. A revision
conflict permits one additional SELECT within the original deadline, without
repeating the claim UPDATE; retirement/identity mismatch does not reread.
Deletion blocks admission/publication. Last release removes only its matching
entry; SQL and fence callbacks execute outside the publication mutex. These are
existing product safeguards, not a second runner-owned progress store.

## Diagnostics and regression ownership

The heartbeat owns its finite diagnostic scan process group and incremental
reader state. Replacement/truncation resets offsets; incomplete final lines are
retried; corruption rebuilds from authoritative raw reports. Stop drains the scan
group before deleting state. Resource snapshots identify their cgroup scope;
missing counters do not change test outcomes. Admission completeness requires the
matching generation's acquire/release pair, not process disappearance alone.

Summed admission waits overlap holder work. Stage wall time, test-body time,
CPU, RSS/PSS, cgroup current/peak and memory occupancy answer different questions.
Memory fields overlap, summed RSS counts shared pages repeatedly, and cumulative
pressure counters need timestamp deltas. A canceled or truncated run is not a
complete performance control; rejected overlap measurements remain historical
evidence, not approval to change current defaults.

| Contract | Existing regression owners |
| --- | --- |
| Make/CI budgets, group precedence and stage scheduling | [Scheduler tests](../../optools/ut_schedule_test.go) |
| Prebuilt execution, high-footprint admission, fallback and deadlines | [Embedded scheduler tests](../../optools/ut_embedded_schedule_test.go) |
| Race detector scope: rotation, nightly mode, job split and fallbacks | [Race scope tests](../../optools/ut_race_scope_test.go) and [racyroots tests](../../optools/racyroots/main_test.go) |
| Inventory, batch partition, remaining-budget fallback and helper ownership | [Inventory tests](../../optools/ut_inventory_test.go) |
| Forced cleanup, status 125 and stale process identity | [Cleanup tests](../../optools/ut_schedule_cleanup_test.go) |
| Atomic report transfer, native preparation and diagnostic summaries | [Tool tests](../../optools/ut_tools_test.go) and [native owner](../../optools/ut_native_test.go) |
| Report validity, partial failure and package completion | [Report tests](../../optools/ut_report_test.go) |
| Link leases, incremental diagnostics and heartbeat cancellation | [Kernel lease tests](../../optools/ut_link_gate_linux_test.go) and [reader tests](../../optools/ut_incremental_test.go) |
| Cluster-admission evidence | [Holder evidence tests](../../optools/ut_holder_test.go) |

This navigation does not claim a new test run, current CI success or a measured
speedup from documentation consolidation. [DML fixture costs](DML_TEST_COST_REDUCTION.md),
[startup allocation](UT_STARTUP_ALLOCATION.md) and [owner-local costs](ut-race-owner-costs.md)
retain their distinct contracts.

## Historical designs and measurements

The following immutable records preserve the complete experiments, coverage maps,
failure diagnostics and approval history. They include rejected treatments and
adverse resource results. Their timings and validation belong to their recorded
revisions and environments; private machine-local artifacts are not supplied by
these links.

| Historical record | Contents |
| --- | --- |
| [Execution and fixture optimization](https://github.com/matrixorigin/matrixone/blob/6cbe375b49696021d72778baa292a66287f080bd/docs/design/UT_EXECUTION_AND_FIXTURE_OPTIMIZATION.md) | Fixture compatibility, overlap revisions, diagnostics and rejected default promotion. |
| [Cost attribution and scheduling](https://github.com/matrixorigin/matrixone/blob/6cbe375b49696021d72778baa292a66287f080bd/docs/design/UT_COST_ATTRIBUTION_AND_SCHEDULING.md) | Native/readiness ownership and the superseded compile-only decision. |
| [Light link admission](https://github.com/matrixorigin/matrixone/blob/6cbe375b49696021d72778baa292a66287f080bd/docs/design/UT_LIGHT_LINK_ADMISSION.md) | Kernel leases, incremental reader design and local validation. |
| [Light resource experiments](https://github.com/matrixorigin/matrixone/blob/6cbe375b49696021d72778baa292a66287f080bd/docs/design/UT_LIGHT_RESOURCE_BUDGET.md) | Superseded task defaults, rejected prebuild experiment and fixture mappings. |
| [Temporary binary link cost](https://github.com/matrixorigin/matrixone/blob/6cbe375b49696021d72778baa292a66287f080bd/docs/design/RACE_UT_LINK_COST.md) | DWARF tradeoff, matched link measurements and failure caveat. |
| [Resource attribution](https://github.com/matrixorigin/matrixone/blob/6cbe375b49696021d72778baa292a66287f080bd/docs/design/UT_RESOURCE_ATTRIBUTION.md) | Resource timelines and CN-state contamination/restore boundaries. |
| [Critical-path revisions](https://github.com/matrixorigin/matrixone/blob/6cbe375b49696021d72778baa292a66287f080bd/docs/design/pr29760-race-ut-critical-path.md) | Complete batch-generation/coverage maps, CDC/HAKeeper corrections and resource acceptance evidence. |
