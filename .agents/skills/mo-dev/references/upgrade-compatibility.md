# Upgrade compatibility contract

MatrixOne supports **shutdown upgrade only**. Stop all services, replace the
binaries and restart on the same data. Rolling upgrades and in-place downgrades
are outside the supported path.

Follow the changed operation to the consumer identified in the existing change
map. A dependency can change identifier matching or stored keys even when the
format stays the same. Use only the applicable sections. Reuse author or CI
evidence for the same source, behavior and artifact while its inputs remain valid.

## Choose the predecessor and check released capabilities

- When a check needs a released baseline, pin the supported official artifact
  or published tag and commit. For a patch, use the latest supported GA
  predecessor on its release line. For the next major, use the latest GA of
  the supported predecessor line at release time. `releases/latest` can point
  to a different hotfix line. Add older sources only for distinct supported
  paths. Identify any required source that could not be verified.
- At a **release cut**, compare the predecessor's public registrations and
  behavior tests toward the candidate. Inspect maintenance fixes since the
  last reconciled release, or since divergence on the first pass, including
  fixes absent from release notes. Look for target-side removals and
  capabilities never ported. Track pending maintenance features separately
  and refresh the affected comparison if another GA ships before the cut.
- A **PR or forward-port** checks its affected capability. Exercise the old
  entry point with its expected result or error, or verify the supported
  replacement for an explicitly retired feature. For a stateless contract,
  reuse a focused target test with a documented or released result, or a
  compatible client.

## Check shared ID allocations and overloads

- Compare changed allocations at pinned release and peer-branch revisions
  sharing the registry. Check names moving to different numbers, numbers reused by
  other names, and released or reserved slots. Exclude the end sentinel.
  Distinguish candidate conflicts from existing divergence. Before landing
  an allocation, refresh only comparisons whose registry inputs changed.
- Follow the consumer to executable dispatch. It can use the encoded function
  ID, rebind a saved name while keeping the overload ordinal, or rebind SQL.
  Check affected positions, argument and result types, and whether a new
  overload shadows a released call. For a fresh allocation that preserves
  existing calls, the registry comparison and binding evidence close the
  upgrade check. Use the repository checker where available.

## Catalog upgrades follow release boundaries

- Both release lines share the published catalog history. Resolve the pair
  `(Version, VersionOffset)` from the release. A patch with unchanged catalog
  semantics may reuse that pair. Freeze shipped entries, order and effects,
  including SQL inherited from shared definitions. New migrations after
  publication need a successor version with its own offset. Per-tenant
  progress recorded by version cannot distinguish two offsets.
- Consolidate unpublished migrations under one pending target. If the
  maintenance line ships that version first, carry its published entries
  forward and move the remaining migrations to the successor. Differences
  between development snapshots alone do not establish a supported upgrade.
- For release validation or a change requiring or altering a migration, stop
  the official predecessor and open its data on the candidate. Check the source
  and final catalog pair, final readiness and the affected system or tenant
  operation. Use an existing tenant for tenant migrations, and check fresh
  bootstrap when initialization changes. Where progress can be interrupted,
  verify failed steps roll back and retries finish without duplicating committed
  effects. At release, reopen the migrated data after restart.

## Preserve or explicitly migrate released semantics

- For an affected stored definition, use a release-produced fixture to check
  its meaning on old rows and later writes. For example, omit the defaulted
  column on INSERT, resolve the original identifiers, or recompute a generated
  key and verify lookup and duplicate rejection. Compare fresh definitions
  when they intentionally bind differently. A decoder may need just archived
  bytes. Use a stopped upgrade when startup and reopened state matter together.
- Keep released IDs decodable while supported artifacts carry them. If existing
  values must change, use the owning binder, decoder or migration path. Verify
  materialized values, dependent indexes and resumable rebuild where affected.
  Resolve legacy behavior outside the per-row path when possible.
- For backup or snapshot restore, check the format and binding evidence
  available to the loader. A SQL-only archive may admit two meanings for the
  same DDL. Verify unresolved or contradictory bindings are rejected before
  the target definition or rows change. On success, use the restored object. To
  attribute a failure to the base, use the same artifact on the clean base
  and an unaffected control if needed.
- For documented exclusions, verify the prescribed preflight, rejection and
  recovery for the affected state. If recovery requires a stopped pre-upgrade
  backup, state which subsequent writes restoring it would lose. The 4.2 guide
  gives examples for historical CDC and Iceberg snapshots.
  [4.2 shutdown upgrade guide](../../../../docs/guides/upgrade-4.2-to-main.md)

## In-cluster RPC: no mixed-version obligations

CN, TN, LogService and proxy run the same binary after shutdown. An internal
proto field, plan node, operator or function needs only same-generation peers.
Per-feature `MORPCVersion` gates, `AllCNsSupportProtocol` probes and old-peer
fallbacks have no supported consumer on that path. Leave existing gates to a
dedicated cleanup. A review finding must identify an affected supported consumer.

## When to bump MORPCVersion

Change `MORPCLatestVersion` when incompatible RPC framing, handshake or envelope
would cause different generations to misdecode bytes. Reject the mismatch at
connect time. A deliberate project decision to support mixed-version execution
also requires a new protocol design.

## What still must stay compatible

Retained catalog and tenant data, TAE objects and checkpoints, WAL/LogService
records, saved definitions, index files, backups and configuration remain in
scope even if they originated before the supported predecessor. For a new
disk format or a change to its selection, verify that an existing setting
or default still writes the released layout and that explicit opt-in selects
the new layout. Check the emitted format with a known fixture, format marker
or independent reader. Reuse existing format-equivalence evidence for a
buffer-only refactor.

MySQL clients, cross-cluster publication/subscription,
CDC sinks and external tools can be independently versioned. Validate the
changed producer/consumer direction against its supported input.
