# Upgrade compatibility contract

MatrixOne supports **shutdown upgrade only**: stop every service in the cluster,
replace the binaries, start the cluster. Rolling upgrade, where old and new
CN/TN/LogService/proxy binaries serve one cluster at the same time, is not
supported. Downgrade (starting an older binary on data written by a newer one)
is not supported.

Follow the affected operation or writer/reader from the existing change map.
A change in Go, a codec or a SQL helper can change what an old identifier or
stored key means even when its bytes stay the same. Limit the review to the
affected contract. Reuse valid author or CI evidence for the same source,
target behavior and artifact. For a follow-up review, repeat only the checks
whose inputs changed.

## Choose the predecessor and check released capabilities

- For a supported upgrade, pin the official source artifact or published tag
  and commit for the target's upgrade path. For a patch, use the latest
  supported GA predecessor on its release line. For the next major, use the
  latest GA of the supported predecessor line at release time. GitHub's
  `releases/latest` can point to a hotfix on another line. Verify any
  additional supported source only when it exercises a distinct contract.
  Report any required release proof whose source cannot be verified.
- At a **release cut**, compare from the predecessor toward the candidate.
  Use the predecessor's public registrations and behavior tests, including
  additions and fixes from maintenance release notes. Look for entries removed
  on the target as well as features never ported. In a **single forward-port
  or PR**, check just the affected capability. Coordinate pending features and
  reserved IDs against the maintenance branch. Refresh the affected comparison
  if another GA ships before the cut.
- For an affected capability, exercise the old entry point with its released
  inputs and expected results or errors. For SQL this requires a callable
  overload, even if the numeric slot is reserved. For an intentional retirement,
  verify the project's supported migration or replacement for existing users
  and data.

## Check shared ID allocations and overloads

- Compare affected allocations in both directions against the supported release
  and pinned peer branches sharing the registry. Check for name moves, slot reuse,
  removed or reserved slots and released overloads shadowed by a new binding.
  Exclude the end sentinel. Keep existing divergence distinguishable from
  conflicts introduced by the PR.
- Check affected function names, encoded overload positions, argument and
  result types, and the implementation selected by the consumer. It may
  dispatch by ID, keep an ordinal while rebinding a name, or rebind SQL.
  For a fresh allocation, a registry comparison and binding check suffice
  when existing calls and artifacts retain their meaning. Use the repository
  checker where available. Escalate to a release artifact when a released
  binding or result can change.

## Catalog upgrades follow release boundaries

- Resolve the catalog pair `(Version, VersionOffset)` from the supported
  product release. Both lines share one published migration history. A patch
  with unchanged catalog semantics may reuse its pair. Freeze shipped
  entries, order and effects, including SQL pulled from shared definitions.
  A new migration after publication needs a successor catalog version with
  its own offset. Increasing only the offset of a shipped version cannot
  distinguish per-tenant progress under that version.
- Consolidate unpublished work under one pending target. If a maintenance
  release ships that catalog version first, carry its published entries forward
  and move the remaining unpublished migrations to the successor. Differences
  between development snapshots alone do not establish a supported upgrade.
- For release validation or a change requiring or altering a migration, stop
  the official predecessor and start the candidate on the same data. Check
  the source and final catalog pair, final readiness and the affected system
  or existing tenant operation. At release, reopen the migrated data after
  restart. Compare fresh bootstrap or new tenants when their initialization
  changes. Exercise rollback, retry and completion without duplicate effects
  when migration can be interrupted.

## Preserve or explicitly migrate released semantics

- Identify what the release wrote and how upgraded code consumes it. Preserve
  the meaning of existing definitions by default, including when later writes
  reevaluate them. Use the existing owner to distinguish released definitions
  from newly bound ones. Prefer binding, decoding or migration time to avoid
  per-row compatibility work. Remove superseded development-only branches
  in the changed scope.
- When a fix deliberately changes an existing definition's behavior, state
  the intended result and use the existing migration or rebuild owner. Verify
  consistency across the definition, materialized values and dependent indexes
  where affected. Exercise interruption and retry if the change can leave
  durable partial progress. Keep decoding a released ID consistently while
  any supported artifact can still carry it.
- For changed released behavior, capture the source result and exercise the
  same operation on a release-produced artifact. Omit a saved default on
  INSERT, resolve existing identifiers, or recompute a generated key and
  check indexed lookup and duplicate rejection, according to the change.
  Compare a fresh target definition when its semantics differ. A released
  fixture can prove a decoder change without starting a cluster. Use a
  stopped upgrade when the claim depends on startup or stored state being
  reopened and used together.
- For affected backup and restore paths, inspect the artifact's format and
  binding source. A SQL-only archive rebinds declarations while a bound
  payload can carry numeric identities. Exercise the applicable load or
  snapshot restore and then use the restored definition. To identify an
  existing failure, reproduce the same rejection with the same artifact on a
  verified clean base. Use a control artifact with unchanged identities when
  needed to distinguish schema validation from function decoding.
- If changed writes or migrations affect a rollback plan, state when the
  pre-upgrade backup must be taken, how to restore it, and which post-upgrade
  changes that restore would lose. Keep forward-upgrade evidence separate
  from any downgrade experiment. Do not require a downgrade matrix for
  normal changes.

## In-cluster RPC: no mixed-version obligations

Peers inside one cluster always run the same binary. Therefore:

- Do not add a per-feature `MORPCVersion` constant, bump `MORPCLatestVersion`,
  or gate a feature on `AllCNsSupportProtocol`, a heartbeat-reported protocol
  version, or any other "all peers support X" capability check.
- Do not add legacy encode/decode paths, neutral fallbacks, or downgraded plans
  for an older peer.
- A new or changed proto field, plan node, operator, table function, function
  overload, query-service method, or `mo_ctl` command needs no version gate.
- Reviewers must not request these mechanisms or block a change for lacking
  them. "An old CN would not understand this" is not a finding.

Existing gates stay until a dedicated cleanup PR removes them. Do not extend
them for new features, and do not remove unrelated gates inside a feature PR.

## When to bump MORPCVersion

`MORPCVersion` is a protocol generation, like the NFS major version. It changes
rarely, only when:

1. the RPC framing, handshake, or message envelope changes so that two different
   generations would misdecode each other's bytes; the bump exists so that a
   misconfigured mixed deployment fails at connect time instead of corrupting
   data; or
2. the project deliberately reintroduces mixed-version operation as a supported
   mode, which is a design-level decision recorded in a design document.

Adding features, fields, operators, or functions is never by itself a reason
to bump.

## What still must stay compatible

Shutdown upgrade still means a new binary starts on data an older binary
wrote. These remain hard compatibility contracts and valid review findings:

- **Persisted state:** catalog rows and system tables, TAE object/block and
  checkpoint formats, WAL/LogService records, persisted views/plans/expressions,
  index metadata and index files, configuration files. A new binary must read
  persisted data from supported released sources, either directly or through a
  bootstrap upgrade step. A supported deployment's retained data and snapshots
  remain in scope even when originally created by an earlier release. New on-disk
  formats are opt-in; never flip a global default.
- **Upgrade steps:** catalog/schema migrations run once at startup, are
  idempotent, and survive a crash part-way through followed by a restart.
- **Backup/restore:** a backup taken by an older binary restores on a newer one.
- **Released operations and external boundaries** include callable SQL and its
  results or errors, the MySQL client protocol, cross-cluster publication and
  subscription, CDC sinks and external tools. Each independently versioned
  consumer keeps its compatibility contract.

A valid compatibility finding names one of these surfaces and a concrete
released or external input that the target misreads, rejects, loses or
reevaluates incorrectly.
