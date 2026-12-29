// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package databranchutils

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

// BranchSnapshotKind is the value stored in mo_snapshots.kind for rows that
// are managed by the data-branch protect-snapshot mechanism. The `kind`
// column is the single source of truth for "is this snapshot managed by
// branch".
const BranchSnapshotKind = "branch"

// AlterLineageLevel marks an internal mo_branch_metadata edge created by
// ALTER's copy-and-swap. It preserves physical history but is not a logical
// branch fork.
const AlterLineageLevel = "alter"

func IsAlterLineageLevel(level string) bool {
	return level == AlterLineageLevel || strings.HasPrefix(level, AlterLineageLevel+":")
}

func NextAlterLineageLevel(parentLevel string) string {
	if IsAlterLineageLevel(parentLevel) {
		return parentLevel
	}
	if parentLevel == "" {
		return AlterLineageLevel
	}
	return AlterLineageLevel + ":" + parentLevel
}

// isLogicalBranchOwnerLevel reports whether a live metadata row represents a
// logical branch. A plain "alter" row exists only for a historical source,
// while "alter:<level>" carries the logical ownership inherited across
// ALTER's copy-and-swap.
func isLogicalBranchOwnerLevel(level string) bool {
	return !IsAlterLineageLevel(level) || strings.HasPrefix(level, AlterLineageLevel+":")
}

// BranchSnapshotSnamePrefix is the sname prefix used by branch-owned snapshot
// rows. The suffix is the decimal child table id. Keep this in sync with the
// design doc §4.3.
const BranchSnapshotSnamePrefix = "__mo_branch_"

// BranchSnapshotName returns the sname used in mo_snapshots for the branch
// protect snapshot of a child table. Child table ids are cluster-unique, so
// the name is globally unique without any additional qualifier.
func BranchSnapshotName(childTableID uint64) string {
	return BranchSnapshotSnamePrefix + strconv.FormatUint(childTableID, 10)
}

// ParseBranchSnapshotName extracts the child table id from a branch-managed
// snapshot name. It rejects user snapshots and malformed internal names.
func ParseBranchSnapshotName(name string) (uint64, bool) {
	if !strings.HasPrefix(name, BranchSnapshotSnamePrefix) {
		return 0, false
	}
	id, err := strconv.ParseUint(strings.TrimPrefix(name, BranchSnapshotSnamePrefix), 10, 64)
	return id, err == nil
}

// BranchReclaimDag is an in-memory picture of mo_branch_metadata suitable for
// running the reclaim DAG walk. `Children` is an adjacency list keyed on
// parent table id; `Info` maps every known table id to its metadata row.
//
// It is a distinct, slimmer structure from the LCA-oriented DataBranchDAG
// defined in branch_dag.go: the reclaim walk only cares about
// (parent, deleted) and would waste work computing depths or LCA pointers.
type BranchReclaimDag struct {
	Children map[uint64][]uint64
	Info     map[uint64]BranchReclaimNode
}

// BranchReclaimNode is the per-tid metadata needed by the reclaim walk.
type BranchReclaimNode struct {
	ParentTableID uint64
	CloneTS       int64
	Creator       uint64
	Level         string
	Deleted       bool
}

// HistoricalLineageEdge identifies the physical table edge protected by an
// ALTER-owned branch snapshot. The catalog identity fields come from the
// matching kind='branch' snapshot row.
type HistoricalLineageEdge struct {
	ChildTableID  uint64
	ParentTableID uint64
	CloneTS       int64
	AccountName   string
	DatabaseName  string
	TableName     string
}

// HistoricalSource is a normalized user snapshot or active PITR retention
// window. OldestTS is a fixed snapshot timestamp or the rolling PITR lower
// bound calculated at the owning statement's timestamp.
type HistoricalSource struct {
	Level        string
	AccountName  string
	DatabaseName string
	TableName    string
	ObjectID     uint64
	OldestTS     int64
	UserSnapshot bool
}

// AlterLineageCompactionPlan lists the paired catalog rows that can be
// removed without disconnecting a live logical branch or active historical
// source.
type AlterLineageCompactionPlan struct {
	TableIDs      []uint64
	SnapshotNames []string
}

// NewBranchReclaimDag builds the reclaim DAG from a flat list of metadata
// rows (shape shared with NewDAG).
func NewBranchReclaimDag(rows []DataBranchMetadata) BranchReclaimDag {
	dag := BranchReclaimDag{
		Children: make(map[uint64][]uint64, len(rows)),
		Info:     make(map[uint64]BranchReclaimNode, len(rows)),
	}
	for _, r := range rows {
		dag.Info[r.TableID] = BranchReclaimNode{
			ParentTableID: r.PTableID,
			CloneTS:       r.CloneTS,
			Creator:       r.Creator,
			Level:         r.Level,
			Deleted:       r.TableDeleted,
		}
		if r.PTableID != 0 {
			dag.Children[r.PTableID] = append(dag.Children[r.PTableID], r.TableID)
		}
	}
	return dag
}

// PitrRetentionLowerBound returns the oldest timestamp retained by a PITR at
// the supplied statement time. It never reads the wall clock itself, keeping
// frontend and compile-layer decisions on the same boundary.
func PitrRetentionLowerBound(now time.Time, length int, unit string) (int64, error) {
	if length < 0 {
		return 0, moerr.NewInvalidInputNoCtxf("invalid PITR length %d", length)
	}
	now = now.UTC()
	var lower time.Time
	switch unit {
	case "h":
		lower = now.Add(-time.Duration(length) * time.Hour)
	case "d":
		lower = now.AddDate(0, 0, -length)
	case "mo":
		lower = now.AddDate(0, -length, 0)
	case "y":
		lower = now.AddDate(-length, 0, 0)
	default:
		return 0, moerr.NewInvalidInputNoCtxf("unknown PITR unit %q", unit)
	}
	return lower.UnixNano(), nil
}

// A generation is protected if any matching source starts at or before its
// clone timestamp. Index the earliest boundary per scope once, instead of
// scanning and copying all owners for every disconnected lineage.
type historicalScope struct {
	level, account, database, table string
	objectID                        uint64
}

type historicalBounds map[historicalScope]int64

func indexHistoricalSources(sources []HistoricalSource) historicalBounds {
	bounds := make(historicalBounds, len(sources))
	record := func(key historicalScope, ts int64) {
		if old, ok := bounds[key]; !ok || ts < old {
			bounds[key] = ts
		}
	}
	for _, source := range sources {
		key := historicalScope{level: strings.ToLower(source.Level)}
		switch key.level {
		case "table":
			if source.ObjectID != 0 {
				record(historicalScope{objectID: source.ObjectID}, source.OldestTS)
			}
			key.table = source.TableName
			fallthrough
		case "database":
			key.database = source.DatabaseName
			fallthrough
		case "account":
			key.account = source.AccountName
		case "cluster":
		default:
			continue
		}
		record(key, source.OldestTS)
	}
	return bounds
}

func (bounds historicalBounds) oldest(component []uint64, edges map[uint64]HistoricalLineageEdge) (int64, bool) {
	oldest, found := bounds[historicalScope{level: "cluster"}]
	include := func(key historicalScope) {
		if ts, ok := bounds[key]; ok && (!found || ts < oldest) {
			oldest, found = ts, true
		}
	}
	for _, id := range component {
		// A table snapshot may name a root without a metadata row, or an
		// earlier physical ID whose name has changed.
		include(historicalScope{objectID: id})
		if edge, ok := edges[id]; ok {
			include(historicalScope{level: "account", account: edge.AccountName})
			include(historicalScope{level: "database", account: edge.AccountName, database: edge.DatabaseName})
			include(historicalScope{level: "table", account: edge.AccountName, database: edge.DatabaseName, table: edge.TableName})
		}
	}
	return oldest, found
}

// ComputeAlterLineageCompactionPlan finds ALTER-only generations that no
// longer have an owner. A live logical branch conservatively owns its entire
// connected component so sibling/ancestor LCA paths are never disconnected.
func ComputeAlterLineageCompactionPlan(
	dag BranchReclaimDag,
	edges map[uint64]HistoricalLineageEdge,
	sources []HistoricalSource,
) AlterLineageCompactionPlan {
	return computeAlterLineageCompactionPlan(dag, edges, sources, nil)
}

func computeAlterLineageCompactionPlan(
	dag BranchReclaimDag, edges map[uint64]HistoricalLineageEdge, sources []HistoricalSource,
	historicalBranches map[uint64]struct{},
) AlterLineageCompactionPlan {
	visited := make(map[uint64]struct{}, len(dag.Info))
	plan := AlterLineageCompactionPlan{}
	bounds := indexHistoricalSources(sources)

	for start := range dag.Info {
		if _, ok := visited[start]; ok {
			continue
		}
		component, logicalOwner := dag.connectedComponent(start, visited)

		if logicalOwner {
			continue
		}
		var liveAncestors map[uint64]struct{}
		if len(historicalBranches) != 0 && slices.ContainsFunc(component, func(id uint64) bool {
			_, retained := historicalBranches[id]
			return retained
		}) {
			// Restore can reconstruct the snapshot branch's own historical
			// ancestors. The paths from the current tables to their old
			// generations must survive for comparisons with a restored branch.
			liveAncestors = dag.liveGenerationAncestors(component)
		}
		oldest, owned := bounds.oldest(component, edges)
		for _, tableID := range component {
			meta, ok := dag.Info[tableID]
			if !ok || !IsAlterLineageLevel(meta.Level) {
				continue
			}
			if _, needed := liveAncestors[tableID]; needed {
				continue
			}
			edge, ok := edges[tableID]
			if ok && (edge.ChildTableID != tableID ||
				edge.ParentTableID != meta.ParentTableID || edge.CloneTS != meta.CloneTS) {
				continue
			}
			// A live row without its identity-matched snapshot is retained
			// conservatively. A deleted row may legitimately have no snapshot:
			// plain DROP reclaims branch snapshots before the last historical
			// owner disappears. Once that owner is gone, deleting the orphaned
			// metadata row (and the deterministic snapshot name, idempotently)
			// closes the lifecycle instead of leaking one row per ALTER.
			if !ok && !meta.Deleted {
				continue
			}
			if owned && oldest <= meta.CloneTS {
				continue
			}
			plan.TableIDs = append(plan.TableIDs, tableID)
			plan.SnapshotNames = append(plan.SnapshotNames, BranchSnapshotName(tableID))
		}
	}

	sort.Slice(plan.TableIDs, func(i, j int) bool { return plan.TableIDs[i] < plan.TableIDs[j] })
	sort.Strings(plan.SnapshotNames)
	return plan
}

// Filter only the components still eligible after checking system owners.
// Each component is visited once, including any retired logical branches.
func (dag BranchReclaimDag) filterLineageOwners(
	edges map[uint64]HistoricalLineageEdge, sources []HistoricalSource,
	loadTenantSnapshots func([]string, []uint32) ([]HistoricalSource, error),
) (AlterLineageCompactionPlan, []HistoricalSource, []uint64, error) {
	plan := ComputeAlterLineageCompactionPlan(dag, edges, sources)
	if len(plan.TableIDs) == 0 {
		return plan, sources, nil, nil
	}
	accounts := make(map[string]struct{})
	branchOwners := make(map[uint32]struct{})
	var retired []uint64
	visited := make(map[uint64]struct{})
	for _, start := range plan.TableIDs {
		component, _ := dag.connectedComponent(start, visited)
		for _, id := range component {
			if edge, ok := edges[id]; ok && edge.AccountName != "" && edge.AccountName != "sys" {
				accounts[edge.AccountName] = struct{}{}
			}
			if node, ok := dag.Info[id]; ok && node.Deleted && isLogicalBranchOwnerLevel(node.Level) {
				retired = append(retired, id)
				if node.Creator != 0 {
					branchOwners[uint32(node.Creator)] = struct{}{}
				}
			}
		}
	}
	if len(accounts) != 0 || len(branchOwners) != 0 {
		local, err := loadTenantSnapshots(slices.Sorted(maps.Keys(accounts)), slices.Sorted(maps.Keys(branchOwners)))
		if err != nil {
			return AlterLineageCompactionPlan{}, nil, nil, err
		}
		if len(local) != 0 {
			sources = append(sources, local...)
			plan = ComputeAlterLineageCompactionPlan(dag, edges, sources)
		}
	}
	return plan, sources, retired, nil
}

// CompleteAlterLineageCompactionPlan checks the physical owners' snapshot
// catalogs before deleting any edge. Only components still eligible for
// reclamation after the system owners have been evaluated need tenant reads.
func CompleteAlterLineageCompactionPlan(
	dag BranchReclaimDag, edges map[uint64]HistoricalLineageEdge, sources []HistoricalSource,
	loadTenantSnapshots func([]string, []uint32) ([]HistoricalSource, error),
	loadSnapshotTables func([]HistoricalSource, []uint64) ([]HistoricalSnapshotTable, error),
) (AlterLineageCompactionPlan, error) {
	plan, sources, retired, err := dag.filterLineageOwners(edges, sources, loadTenantSnapshots)
	if err != nil || len(plan.TableIDs) == 0 || len(retired) == 0 {
		return plan, err
	}
	// Find retired branch generations that a user snapshot can restore.
	// Their links to current tables can predate the user snapshot.
	slices.Sort(retired)
	tables, err := loadSnapshotTables(dag.HistoricalSnapshotSourcesForRetiredBranches(sources, retired), retired)
	if err != nil {
		return AlterLineageCompactionPlan{}, err
	}
	if len(tables) == 0 {
		return plan, nil
	}
	historicalBranches := make(map[uint64]struct{}, len(tables))
	for _, table := range tables {
		historicalBranches[table.TableID] = struct{}{}
	}
	return computeAlterLineageCompactionPlan(dag, edges, sources, historicalBranches), nil
}

func HistoricalSnapshotSourceSQL() string {
	return fmt.Sprintf(
		"select ts, level, account_name, database_name, table_name, obj_id from %s.%s where kind = 'user'",
		catalog.MO_CATALOG, catalog.MO_SNAPSHOTS,
	)
}

func LineageSnapshotAccountsSQL(accounts []string, branchOwners ...uint32) string {
	var scopes []string
	names := make([]string, len(accounts))
	for i, account := range accounts {
		names[i] = sqlquote.String(account)
	}
	if len(names) != 0 {
		scopes = append(scopes, "account_name in ("+strings.Join(names, ",")+")")
	}
	if len(branchOwners) != 0 {
		ids := make([]uint64, len(branchOwners))
		for i, id := range branchOwners {
			ids[i] = uint64(id)
		}
		scopes = append(scopes, "account_id in ("+catalogObjectIDsSQL(ids)+")")
	}
	scope := strings.Join(scopes, " or ")
	if len(scopes) > 1 {
		scope = "(" + scope + ")"
	}
	return "select account_id from mo_catalog.mo_account where account_id > 0 and " + scope + " order by account_id"
}

func (d BranchReclaimDag) liveGenerationAncestors(component []uint64) map[uint64]struct{} {
	ancestors := make(map[uint64]struct{})
	for _, id := range component {
		node, ok := d.Info[id]
		if !ok || node.Deleted {
			continue
		}
		for ancestor := id; ancestor != 0; ancestor = d.Info[ancestor].ParentTableID {
			if _, visited := ancestors[ancestor]; visited {
				break
			}
			ancestors[ancestor] = struct{}{}
		}
	}
	return ancestors
}

func (d BranchReclaimDag) connectedComponent(
	start uint64,
	visited map[uint64]struct{},
) (component []uint64, hasLiveLogicalBranch bool) {
	stack := []uint64{start}
	for len(stack) > 0 {
		last := len(stack) - 1
		tableID := stack[last]
		stack = stack[:last]
		if tableID == 0 {
			continue
		}
		if _, ok := visited[tableID]; ok {
			continue
		}
		visited[tableID] = struct{}{}
		component = append(component, tableID)

		if meta, ok := d.Info[tableID]; ok {
			if !meta.Deleted && isLogicalBranchOwnerLevel(meta.Level) {
				hasLiveLogicalBranch = true
			}
			if meta.ParentTableID != 0 {
				stack = append(stack, meta.ParentTableID)
			}
		}
		stack = append(stack, d.Children[tableID]...)
	}
	return component, hasLiveLogicalBranch
}

// ComponentHasLiveLogicalBranch reports whether the lineage component that
// contains start has a live logical branch owner. Plain "alter" rows only pin
// historical physical generations and do not represent logical branches.
func (d BranchReclaimDag) ComponentHasLiveLogicalBranch(start uint64) bool {
	_, hasLiveLogicalBranch := d.LineageComponent(start)
	return hasLiveLogicalBranch
}

// LineageComponent returns all related physical table IDs, including deleted
// generations and roots, and reports whether a live logical branch owns them.
func (d BranchReclaimDag) LineageComponent(start uint64) ([]uint64, bool) {
	return d.connectedComponent(start, make(map[uint64]struct{}))
}

// OnlyAlterHistory excludes even retired logical branches: their snapshots
// can still depend on the last live descendant. Roots need not have a row.
func (d BranchReclaimDag) OnlyAlterHistory(component []uint64) bool {
	for _, id := range component {
		if node, ok := d.Info[id]; ok && node.Level != AlterLineageLevel {
			return false
		}
	}
	return true
}

// A LineageBatch keeps component boundaries so lock contention can be
// isolated without separating siblings from their historical owners.
type LineageBatch [][]uint64

func (b LineageBatch) IDs() []uint64 {
	ids := slices.Concat(b...)
	slices.Sort(ids)
	return ids
}

// DiscoverLineageBatches excludes protected histories using the snapshot
// catalogs. Historical table lookups for retired branches stay bounded to
// the locked recheck in CompleteAlterLineageCompactionPlan.
func (d BranchReclaimDag) DiscoverLineageBatches(
	edges map[uint64]HistoricalLineageEdge, sources []HistoricalSource,
	loadTenantSnapshots func([]string, []uint32) ([]HistoricalSource, error), target int,
) ([]LineageBatch, error) {
	plan, _, _, err := d.filterLineageOwners(edges, sources, loadTenantSnapshots)
	if err != nil {
		return nil, err
	}
	return d.lineageBatches(plan.TableIDs, edges, target), nil
}

// lineageBatches packs independent components in tenant order. The account
// is only a locality hint: the locked check still examines every owner of a
// cross-account component. One large component can exceed the batch target.
func (d BranchReclaimDag) lineageBatches(
	candidates []uint64, edges map[uint64]HistoricalLineageEdge, target int,
) []LineageBatch {
	visited := make(map[uint64]struct{})
	byAccount := make(map[string]LineageBatch)
	for _, id := range candidates {
		component, _ := d.connectedComponent(id, visited)
		if len(component) == 0 {
			continue
		}
		var account string
		for _, member := range component {
			if name := edges[member].AccountName; name != "" && (account == "" || name < account) {
				account = name
			}
		}
		byAccount[account] = append(byAccount[account], component)
	}

	var batches []LineageBatch
	var batch LineageBatch
	size := 0
	for _, account := range slices.Sorted(maps.Keys(byAccount)) {
		for _, component := range byAccount[account] {
			if size > 0 && size+len(component) > target {
				batches = append(batches, batch)
				batch, size = nil, 0
			}
			batch = append(batch, component)
			size += len(component)
		}
	}
	if len(batch) > 0 {
		batches = append(batches, batch)
	}
	return batches
}

// BuildAlterLineageSnapshotDeleteSQL deletes only branch-managed snapshots.
func BuildAlterLineageSnapshotDeleteSQL(snames []string) string {
	return BuildBranchSnapshotDeleteSQL(snames)
}

// BuildAlterLineageMetadataDeleteSQL re-checks ALTER ownership at execution
// time so a stale compaction plan cannot delete a logical branch row.
func BuildAlterLineageMetadataDeleteSQL(tableIDs []uint64) string {
	if len(tableIDs) == 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(128 + len(tableIDs)*20)
	b.WriteString("delete from mo_catalog.mo_branch_metadata where table_id in (")
	for i, tableID := range tableIDs {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatUint(tableID, 10))
	}
	b.WriteString(") and (level = 'alter' or level like 'alter:%')")
	return b.String()
}

// SubtreeAllDeleted returns true iff `root` and every descendant reachable
// through the DAG have `Deleted == true`. A root that is not in `Info` is
// treated as "deleted" (i.e. already reclaimable), which matches the
// dangling-metadata case in the design doc (§9.3.1 UT-U7).
//
// Implementation notes:
//   - The walk is cycle-safe: a `visited` set prevents infinite recursion if
//     `mo_branch_metadata` is corrupted into a cycle (e.g. A.parent=B,
//     B.parent=A). A revisited node is treated as "still deleted" so the
//     cycle does not starve an otherwise-reclaimable subtree.
//   - A per-invocation `memo` cache turns the amortised cost from O(N²) to
//     O(N) when the same subtree is evaluated for multiple candidates, which
//     is the common case during cascaded drops.
func (d BranchReclaimDag) SubtreeAllDeleted(root uint64) bool {
	memo := make(map[uint64]bool, len(d.Info))
	visited := make(map[uint64]struct{}, len(d.Info))
	return d.subtreeAllDeletedMemo(root, memo, visited)
}

// SubtreeHasLiveNode reports whether root or any descendant still represents
// a live physical generation. Unlike SubtreeAllDeleted, it intentionally
// walks children even when root has no metadata row; root tables commonly
// appear only as p_table_id. The walk is cycle-safe for corrupted metadata.
func (d BranchReclaimDag) SubtreeHasLiveNode(root uint64) bool {
	visited := make(map[uint64]struct{}, len(d.Info))
	var walk func(uint64) bool
	walk = func(tableID uint64) bool {
		if _, ok := visited[tableID]; ok {
			return false
		}
		visited[tableID] = struct{}{}
		if meta, ok := d.Info[tableID]; ok && !meta.Deleted {
			return true
		}
		for _, childID := range d.Children[tableID] {
			if walk(childID) {
				return true
			}
		}
		return false
	}
	return walk(root)
}

func (d BranchReclaimDag) subtreeAllDeletedMemo(
	root uint64,
	memo map[uint64]bool,
	visited map[uint64]struct{},
) bool {
	if v, ok := memo[root]; ok {
		return v
	}
	if _, seen := visited[root]; seen {
		// Cycle: assume deleted so the cycle does not hold up the rest of
		// the subtree. The enclosing caller's visited bookkeeping prevents
		// an infinite loop regardless of what the true `Deleted` bit says.
		//
		// mo_branch_metadata is supposed to be acyclic (table_id is PK,
		// the row is only ever written once by updateBranchMetaTable).
		// Hitting this branch therefore indicates catalog corruption —
		// surface a WARN so the operator can investigate.
		logutil.Warn(
			"DataBranch-ProtectSnapshot-CycleDetected",
			zap.Uint64("table-id", root),
			zap.String("reason", "mo_branch_metadata ancestor chain forms a cycle; treating node as deleted to avoid infinite recursion"),
		)
		return true
	}
	visited[root] = struct{}{}
	meta, ok := d.Info[root]
	if !ok {
		memo[root] = true
		return true
	}
	if !meta.Deleted {
		memo[root] = false
		return false
	}
	for _, child := range d.Children[root] {
		if !d.subtreeAllDeletedMemo(child, memo, visited) {
			memo[root] = false
			return false
		}
	}
	memo[root] = true
	return true
}

// ComputeBranchReclaimDropList walks the DAG starting from `deadTIDs`,
// climbing to every ancestor and re-checking subtree-all-deleted. The return
// value is the (sorted, deduplicated) list of snames that must be removed
// from mo_snapshots to release protection (§5.3).
//
// Both the ancestor walk (this function) and the subtree check
// (SubtreeAllDeleted) are cycle-safe — a corrupt `mo_branch_metadata` row
// that produces a parent-cycle must never hang the drop path.
func ComputeBranchReclaimDropList(dag BranchReclaimDag, deadTIDs []uint64) []string {
	candidates := make(map[uint64]struct{}, len(deadTIDs)*2)
	for _, tid := range deadTIDs {
		cursor := tid
		// `walkVisited` is scoped to a single dead-tid walk so we can
		// distinguish "hit a sibling's already-seen ancestor" (benign)
		// from "hit a node in our own walk's history" (cycle).
		walkVisited := make(map[uint64]struct{})
		for cursor != 0 {
			if _, inThisWalk := walkVisited[cursor]; inThisWalk {
				logutil.Warn(
					"DataBranch-ProtectSnapshot-CycleDetected",
					zap.Uint64("table-id", cursor),
					zap.Uint64("walk-origin-tid", tid),
					zap.String("reason", "mo_branch_metadata ancestor chain forms a cycle; breaking walk"),
				)
				break
			}
			walkVisited[cursor] = struct{}{}
			if _, seen := candidates[cursor]; seen {
				// Already covered by a previous dead tid's walk (normal
				// fan-out): nothing new above this cursor.
				break
			}
			candidates[cursor] = struct{}{}
			meta, ok := dag.Info[cursor]
			if !ok {
				break
			}
			cursor = meta.ParentTableID
		}
	}

	// Memoise subtree results so `O(candidates)` × `O(subtree)` does not
	// become quadratic when many candidates share ancestors (cascaded drop
	// of a wide subtree).
	memo := make(map[uint64]bool, len(dag.Info))
	visited := make(map[uint64]struct{}, len(dag.Info))
	var drops []string
	for tid := range candidates {
		meta, ok := dag.Info[tid]
		if !ok {
			continue
		}
		// ALTER generations are reclaimed by ComputeAlterLineageCompactionPlan,
		// which also accounts for user snapshots and PITRs. Deleting their
		// identity snapshots here would discard the account/database scope
		// evidence before that historical-owner check runs.
		if IsAlterLineageLevel(meta.Level) {
			continue
		}
		if dag.subtreeAllDeletedMemo(tid, memo, visited) {
			drops = append(drops, BranchSnapshotName(tid))
		}
	}
	sort.Strings(drops)
	return drops
}

// BuildBranchSnapshotDeleteSQL returns the DELETE statement that reclaims
// the given snames from mo_snapshots, or the empty string if there is
// nothing to drop. The caller is responsible for executing it as sys.
//
// Branch snames are synthesised internally as `__mo_branch_<decimal>` so
// they cannot contain quote characters in practice. The only "foreign"
// value in this SQL is thus a known-safe synthesised identifier.
func BuildBranchSnapshotDeleteSQL(snames []string) string {
	if len(snames) == 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(80 + len(snames)*24)
	b.WriteString("delete from mo_catalog.mo_snapshots where kind = '")
	b.WriteString(BranchSnapshotKind)
	b.WriteString("' and sname in (")
	for i, s := range snames {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteByte('\'')
		b.WriteString(s)
		b.WriteByte('\'')
	}
	b.WriteByte(')')
	return b.String()
}

// MarkAndReclaimBranchSnapshotsCore runs the complete shared reclaim pipeline.
// loadDAG must acquire the mo_branch_metadata coordination lock. Keeping the
// lock before markDeleted gives every deletion path the same lock order and
// prevents concurrent sibling drops from each updating one row before trying
// to lock the complete relation.
func MarkAndReclaimBranchSnapshotsCore(
	deadTIDs []uint64,
	loadDAG func() (BranchReclaimDag, error),
	markDeleted func() error,
	execDelete func(snames []string) error,
) error {
	if len(deadTIDs) == 0 {
		return nil
	}
	dag, err := loadDAG()
	if err != nil {
		return err
	}
	if err = markDeleted(); err != nil {
		return err
	}
	for _, tid := range deadTIDs {
		if node, ok := dag.Info[tid]; ok {
			node.Deleted = true
			dag.Info[tid] = node
		}
	}
	return reclaimBranchSnapshotsFromDAG(deadTIDs, dag, execDelete)
}

// ReclaimBranchSnapshotsCore computes and executes reclaim after the caller
// has already persisted table_deleted. It remains available for callers and
// tests that provide an already-updated DAG.
func ReclaimBranchSnapshotsCore(
	deadTIDs []uint64,
	loadDAG func() (BranchReclaimDag, error),
	execDelete func(snames []string) error,
) error {
	if len(deadTIDs) == 0 {
		return nil
	}
	dag, err := loadDAG()
	if err != nil {
		return err
	}
	return reclaimBranchSnapshotsFromDAG(deadTIDs, dag, execDelete)
}

func reclaimBranchSnapshotsFromDAG(
	deadTIDs []uint64,
	dag BranchReclaimDag,
	execDelete func(snames []string) error,
) error {
	drops := ComputeBranchReclaimDropList(dag, deadTIDs)
	if len(drops) == 0 {
		return nil
	}
	return execDelete(drops)
}
