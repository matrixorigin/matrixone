# MatrixOne Adapter

Use only the sections needed for the current probe. This adapter supplies project
entry points and durable decisions; it does not prescribe a full test campaign.

## Instance and connection, when executing SQL

Reuse a known test instance when suitable. Record its actual build/version,
configuration, and topology; the checkout's HEAD alone does not identify a running
binary. If startup is needed, use an isolated launch configuration based on
`etc/launch/launch.toml` and its CN/TN/log configs, with test-owned storage paths
and nonconflicting ports. Follow the existing
[build guidance](../../mo-dev/references/cgo-build-test.md) if a build is needed.

```bash
# MO_LAUNCH_CONFIG is the prepared, isolated launch config, not a generated default.
./mo-service -launch "$MO_LAUNCH_CONFIG"
```

Use the frontend port from that configuration as `MO_PORT`. Run a no-database
`SELECT VERSION(), 1` connection check before selecting or creating a probe
schema. Reuse existing readiness evidence when it is still valid. Change
`enable-auto-id-cache` only for a probe that actually needs that comparison.

## Source entry points, when tracing

| Layer | Path |
|---|---|
| Syntax | `pkg/sql/parsers/dialect/mysql/mysql_sql.y` |
| AST | `pkg/sql/parsers/tree/*.go` |
| Plan/catalog structure | `pkg/sql/plan/build_*.go` -> `pkg/pb/plan/plan.pb.go` |
| Execution | `pkg/sql/colexec/*`, `pkg/sql/compile/*`, `pkg/frontend/*` |
| Introspection | `information_schema.*`, `SHOW CREATE TABLE/VIEW/INDEX` |

Search a field and its accessors with `rg -n '<field-or-accessor>' pkg/`, then
follow transformations and consumers. Generated serialization/getter code may
be part of that path; a reader count alone is not a behavioral verdict.

## Optional SQL probe helper

For independent SQL cases, this example stores complete raw streams on disk and
prints their locations. SQL that depends on session state belongs in one call;
use persistent connections for interactive or multi-session experiments.
Set `MO_PORT` to the chosen instance's port. The helper uses TCP and ignores
client option/login files so implicit databases, init commands, or local sockets
cannot redirect the probe. The user/password defaults below are for a local
test instance; pass any additional connection options explicitly. Keep the
resulting evidence directory local.

```python
import json
import os
from pathlib import Path
import subprocess
import tempfile

BASE = ['mysql', '--no-login-paths', '--protocol=TCP',
        '-h', os.environ.get('MO_HOST', '127.0.0.1'),
        '-P', os.environ['MO_PORT'],
        '-u', os.environ.get('MO_USER', 'dump'),
        '-N', '--raw']
EVIDENCE = Path(tempfile.mkdtemp(prefix='mo-defect-hunt-'))

def show(name, sql, db=None, timeout=120):
    case = Path(tempfile.mkdtemp(prefix='case-', dir=EVIDENCE))
    (case / 'query.sql').write_text(sql, encoding='utf-8')
    result = {'case': name, 'database': db, 'timeout_seconds': timeout,
              'status': 'exited', 'rc': None, 'evidence': str(case)}
    password = os.environ.get('MO_PASS', '111')
    if any(char in password for char in ('\r', '\n', '\x00')):
        raise ValueError('MO_PASS contains unsupported control characters')
    try:
        # MySQL requires --defaults-file before ordinary client options.
        # Use an owner-only, per-call file instead of exposing the secret in argv.
        with tempfile.TemporaryDirectory(prefix='mo-probe-auth-') as auth_dir:
            auth_file = Path(auth_dir) / 'client.cnf'
            # MySQL option files use their own escapes, not JSON's. Preserve
            # other bytes and quote only backslashes and double quotes.
            escaped = os.fsencode(password).replace(b'\\', b'\\\\').replace(b'"', b'\\"')
            fd = os.open(auth_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(fd, 'wb') as config:
                config.write(b'[client]\npassword="' + escaped + b'"\n')
            command = [BASE[0], f'--defaults-file={auth_file}', *BASE[1:]]
            command += (['-D', db] if db is not None else []) + ['-e', sql]
            with (case / 'stdout').open('wb') as out, (case / 'stderr').open('wb') as err:
                p = subprocess.run(command, stdout=out, stderr=err, timeout=timeout)
                result['rc'] = p.returncode
    except subprocess.TimeoutExpired:
        result['status'] = 'timeout'
    except OSError as exc:
        result.update(status='launch-error', error=str(exc))
    (case / 'result.json').write_text(json.dumps(result) + '\n', encoding='utf-8')
    print(json.dumps(result), flush=True)
    return result
```

`show("ready", "SELECT VERSION(), 1")` does not select a possibly nonexistent
database. For stateful cases, create and clean only the schema owned by the
probe. `status=exited` describes client completion, not whether an assertion
passed; inspect `rc` and the raw streams. Timeout preserves partial output and
terminates the local client; it does not establish server cancellation. Inspect
server work before retrying. An uncatchable process termination can leave the
private temporary credential file behind and require manual cleanup. Preserve
binary/text boundaries in comparisons; choose explicit SQL predicates when
client rendering is ambiguous.

## Issue search and policy, when preparing an issue

```bash
gh issue list --repo matrixorigin/matrixone --state all --search "<phrase>" --limit 100 --json number,title,state,url
gh issue view <n> --repo matrixorigin/matrixone --json state,stateReason,labels,body,comments,closedByPullRequestsReferences
```

Narrow or paginate if results hit the limit. Read the discussion and linked fix
before classifying a closed issue. Use the repository's
`.github/ISSUE_TEMPLATE/bug_report.yml` and
[mo-bug-triage](../../mo-bug-triage/SKILL.md) for intake/label policy; the template
currently specifies `kind/bug`, `needs-triage`, and assignee `matrix-meow`.
Only perform writes covered by the user's authorization.

## Prior evidence and decisions

The [probe ledger](matrixone-ledger.md) supports cross-round reuse; append only
when there is useful evidence to retain. Dates include timezone, normally
`Asia/Shanghai (UTC+8)`. Record per-task exclusions in the campaign record. No
subsystem, including partitioned tables, is excluded by this adapter.

| Behavior | Ruling | Source | Date recorded (UTC+8) |
|---|---|---|---|
| `INVISIBLE` indexes still participate in path selection | Intentional metadata-only behavior; verify the ruling's scope if the contract changes | [Maintainer clarification on #26862](https://github.com/matrixorigin/matrixone/issues/26862#issuecomment-6356340741) | 2026-10-23 |
| A cached index file (HNSW, IVF-PQ, CAGRA, fulltext2 or any other index-file cache entry) changed in place outside MatrixOne, with its size unchanged, is accepted by later opens in the same CN process, and searches return different results. Example: with `index-file-check-on-startup` on, open an entry once, rewrite one byte of its cached `data` file, open it again | Intentional (decision 2026-10-29, `check_on_startup`). Every open checks the manifest and the length. With `index-file-check-on-startup` on (off by default), an open also checks the full checksum when the CN process has not yet marked that entry as verified; an entry is marked when it passes that check or when this process writes or rebuilds it, and the marks are cleared when they reach 65,536 entries. A full check on every open is not guaranteed, and neither is exactly one check per restart. A failed check removes the entry and rebuilds it from the rows. The cache directory is CN-private storage written only by MatrixOne; changing its files from outside the process is outside the cache's contract, and per-open full checks were rejected for their cost on large indexes. Still a defect: with the check on, a corrupted cached file that is served instead of rebuilt on an open of an entry not yet verified in this process (for example, the first open after a CN restart); a cached file whose length differs from the recorded size being accepted; a corrupted file returned by a rebuild from the rows | [Index file I/O design](../../../../docs/design/20261024-index-file-io.md), checksum and cache entry decisions and HNSW section; [#32585 comment](https://github.com/matrixorigin/matrixone/issues/32585#issuecomment-7386114735); #33776 | 2026-12-04 |
| A cached HNSW / IVF-PQ / CAGRA / fulltext2 index model keeps returning results from an older snapshot after newer rows are committed, on the same CN or another CN | Intentional eventual consistency. Search does not check freshness; the periodic `IsStale` sweep evicts the entry, by default within about 10–12.5 minutes. Staleness inside that window is not a defect. A probe that asserts freshness first runs `mo_ctl('cn', 'SetVectorIndexFreshnessInterval', '1s')` (and restores `'0'` afterwards) or `mo_ctl('cn', 'EvictVectorIndexCache', '<key from GetVectorIndexCacheKeys>')`. A defect is staleness that persists after the shortened sweep or after eviction | `StaleChecker` comment in `pkg/vectorindex/cache/cache.go`; [cache control design](../../../../docs/design/vector_index_cache_ctl.md) §1–§3; [#32501 comment](https://github.com/matrixorigin/matrixone/issues/32501#issuecomment-6794050762) | 2026-11-11 |
| A vector query leaves out rows whose vector is NULL, where the vector is a column argument of the distance function of its first `ORDER BY` key. Examples: any `... BY RANK WITH OPTION 'mode=...'` query, `mode=force` included, in either direction, over a join, `UNION`, `GROUP BY` or with a window function in the select list (computed over the rows whose vector is not NULL); or, without `BY RANK`, `ORDER BY l2_distance(v, q) LIMIT k` on a column with a vector index whose metric serves the function, whichever plan runs (index search, `auto` branch, exact sort), with a tie-break key or over a join | Intentional (decision 2026-12-03, #33766, #33769). A NULL vector is never an ANN candidate, and the rule is one for every mode and plan: every `BY RANK` query excludes NULL-vector rows; without `BY RANK`, an ascending, limited distance sort on a column that has a vector index serving the metric excludes them too; any other query without `BY RANK` (`DESC`, another metric, no index on the column, no `LIMIT`) keeps SQL semantics and returns them, so a missing NULL-vector row there is a defect. `mode=force` is the exact result over non-NULL vectors. The #33597 NULL-candidate scan is reverted (#33768); the revert is not a regression. `LIMIT` and `OFFSET` count only rows whose vector is not NULL: `mode=auto` returns `min(LIMIT, max(m - OFFSET, 0))` rows for `m` qualifying rows whose vector is not NULL, so a short AUTO page under that count is a defect, and so is an OFFSET page of a covered query that skips or repeats a non-NULL row relative to the larger page. For a NULL-vector question, the oracle is the same query with `AND v IS NOT NULL` on a table without the vector index: a `mode=force` result, or an indexed query's NULL exclusion, that differs from it in rows or distances (ties at the page boundary may be any tied rows) is a defect, and so is a NULL-vector row returned by a query the rule covers. A NULL query vector (literal or parameter) makes every distance NULL: compare it with that oracle. A row whose current vector is NULL that an asynchronously maintained index returns from its old vector is async-index lag ([vector search](../../../../docs/cn/vector_search.md), 异步维护的向量索引, plus the cache row above); it is a defect only if it persists after ISCP has applied the update and the cache entry was evicted. A synchronous IVF-Flat index has no lag | [Filtered vector search design](../../../../docs/design/20261012-filtered-vector-search.md), NULL vectors and Decision log; [#33586 comment](https://github.com/matrixorigin/matrixone/issues/33586#issuecomment-7377479391); #33766; #33769 | 2026-12-03 |
| A file-service cache (memory, disk, index-file, remote or caller-supplied) returns an object's earlier bytes around a delete of the object: a read that checked the object before the delete returns the earlier bytes, "not found" or another error; after `Delete` returns, a read or the memory cache still sees bytes cached by a read in progress, until the delete completes; another CN or TN, a remote-cache response, a caller-supplied cache, the objectio metadata cache or a caller-held result supplies the earlier bytes after the delete completes; a cache file left by a process stop during a delete is indexed again after a restart and serves the earlier bytes; a path written again with different bytes (checkpoint metadata of a retried checkpoint, read in another process) is read with its earlier bytes; a path whose `..` leaves the service's key prefix (with prefix `base`, `../base/dir/object` for `dir/object`) is cached under a second key; a delete completes only after the reads of its object counted before it, which includes reads of the object that began during an earlier delete of it; a `DecodeSharing` result held across a delete and rewrite of its path (the API requires write-once paths); a memory-cache `PostSet` callback that deletes an object whose `PostEvict` notification takes the callback lock it holds (as on main; no caller sets these callbacks) | Intentional (decision 2026-12-05, PR #33544). Scope is the local process: from the start of a delete until it completes, a `Read` of the object reads object storage alone (no cache read or fill, no fill joined or started), `ReadCache` and `TryReadMemoryCache` miss, `DecodeFromBytes` caches nothing, prefetches do nothing, and every disk or index-file publication begun meanwhile starts with its fence tripped; the delete completes after the reads of its object counted before the object's epoch switch return, then clears the memory cache again. Restart, other processes, caller-supplied caches, caches above the file service and `..` paths leaving the prefix are recorded limits; a persistent delete journal, deletion generations, per-read fences and `Delete` waiting for reads were reviewed and rejected. Still a defect: in one process, after a delete completes and with no other process or caller cache involved, a read served from the memory, disk or index-file cache with the deleted object's earlier bytes (including after the path is written again with different bytes); a `Read` that starts after `Delete` returns and before completion served from any cache, or a cache publication of the object made then; a delete that never completes once the reads of its object counted before its epoch switch have returned, or whose completion waits for a read of another object; a range file the loaded cache does not index being read; two spellings of one path inside the service (`a/./b`, `a//b`, `/a/b`) cached under different keys | [File-service cache v2 design](../../../../docs/design/20261126-fileservice-cache-v2.md), "Deletes, eviction and close", "Decisions and known limits" and "Alternatives"; #33544 | 2026-12-05 |
| Two file services of one process with the same index-file directory share its cache (the TN and CNs that one `mo-service` launches with the same disk path, as in `etc/launch` and the other local launch configurations), and one of them deletes an object: the other service's memory cache, disk cache, fills and read counts do not see the delete; a read through the other service that overlaps the delete (begun before it, or begun after it and joining that service's fill begun before it) returns the earlier bytes to its caller; a `LocalFS` delete leaves the shared cache's entries alone; the cache's object entries are named by object path only, so services with different buckets or key prefixes sharing a directory collide; a cache whose last service closed it with a canceled context, before its removals finished, is reopened without the delete | Recorded limit (decision 2026-12-06, PR #33544, bot P1 "peer fill provenance" on f80a0ce000). A cache directory belongs to one process: processes never share one, so a finding that needs two processes on one directory is out of scope. One process shares the index-file cache whenever its services have the same disk path (or index-file directory); those services also share the disk cache's directory on disk only, each through its own disk cache, as on main, and while more than one disk cache uses a directory none keeps cache files open across reads: a delete removes only the files its own disk cache indexes, so a file only another service indexes keeps serving its earlier bytes, also after the path is written again, until that service evicts it or a service caches that name again (which replaces the file); the directory may hold the sum of the services' capacities; a starting disk cache removing an empty directory may make another service's cache write fail once with a warning, its read unaffected. Cache file names and entry names come from the object path only (a range file adds offset and size). A delete by any sharing service makes every lookup of the object's entry miss, through any service, the direct APIs and any spelling, until the delete completes; it keeps the cache open until then; and it trips the shared cache's fence of the entry, so no fill of any sharing service begun before the delete publishes into the shared cache. Only the overlapping read's own result carries the earlier bytes, as in the 2026-12-05 delete row. The reopen case is a restart ("Deletes are not tracked across a restart"). Still a defect: a disk cache that keeps a cache file open across reads while another disk cache of the process uses its directory; a read through a service sharing a directory that fails, or returns bytes of another object or range, because another service evicted, deleted, wrote or loaded a file; after a delete by one service completes, the shared index-file cache serving the deleted object's earlier bytes through any service to a read that did not overlap the delete; a fill of any sharing service begun before the delete completed that publishes the object's entry; a lookup of the entry hitting during the delete through any service or spelling; the shared cache closing while a delete holds it | [File-service cache v2 design](../../../../docs/design/20261126-fileservice-cache-v2.md), "Shared cache directories" under "Decisions and known limits"; `TestDeleteByPeerKeepsItsFillsOutOfSharedIndexCache` and `TestDeleteSharedIndexCacheMissesForEachService` in `pkg/fileservice/disk_cache_lifecycle_test.go`; [#33544 comment](https://github.com/matrixorigin/matrixone/pull/33544#issuecomment-7456999682) | 2026-12-06 |
