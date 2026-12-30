// Copyright 2025 Matrix Origin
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

package frontend

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/panjf2000/ants/v2"
)

const (
	fakeKind = iota
	normalKind
	compositeKind
)

const (
	diffInsert = "INSERT"
	diffDelete = "DELETE"
	diffUpdate = "UPDATE"
)

const (
	diffSideUnknown = iota
	diffSideTarget
	diffSideBase
)

const (
	dataBranchApplyModeOnlineMerge dataBranchApplyMode = iota
	dataBranchApplyModeOnlinePKOnly
	dataBranchApplyModePortableSQL
)

const dataBranchHashmapLimitRate = 0.8

type dataBranchApplyMode int

type branchHashmapAllocator struct {
	upstream  malloc.Allocator
	throttler rscthrottler.RSCThrottler
}

type branchHashmapDeallocator struct {
	upstream  malloc.Deallocator
	throttler rscthrottler.RSCThrottler
	size      uint64
}

var diffTempTableSeq uint64

const dataBranchMergeSpillBuckets = 128

const (
	maxSqlBatchCnt   = objectio.BlockMaxRows * 10
	maxSqlBatchSize  = mpool.MB * 32
	defaultRowBytes  = int64(128)
	tombstoneRowMult = int64(3)
	tombstoneRowDiv  = int64(2)
)

type collectRange struct {
	from             []types.TS
	end              []types.TS
	rel              []engine.Relation
	startBoundaryRel []engine.Relation
}

type branchCollectPath struct {
	ids         []uint64
	times       []types.TS
	lineageOnly []bool
	startAtFork bool
}

func (p branchCollectPath) from(i int) branchCollectPath {
	p.ids, p.times, p.lineageOnly = p.ids[i:], p.times[i:], p.lineageOnly[i:]
	return p
}

// A restored endpoint can retain a schema lineage edge even when the
// pre-restore data on that edge cannot be used for conflict detection.
type restoredPickCollection struct {
	source, destination branchCollectPath
	applySourceDelta    bool
}

type pickSourceBefore struct {
	relation engine.Relation
	at, end  types.TS
	path     branchCollectPath
}

func (r collectRange) startBoundary(i int) engine.Relation {
	if i < 0 || i >= len(r.startBoundaryRel) {
		return nil
	}
	return r.startBoundaryRel[i]
}

// branchMetaInfo describes the lineage relationship between the two
// endpoints of a `data branch diff` request, expressed entirely as
// the DAG paths from the LCA (lowest common ancestor) down to each
// endpoint.
//
// All downstream consumers (decideCollectRange, hashDiff,
// findDeleteAndUpdateBat, …) derive whatever they need from these
// paths through the helper methods on this struct, so the path
// fields are the single source of truth for diff lineage.
//
// Path encoding. Index 0 is the LCA itself; the last index is the
// endpoint. pathFromLCAToXxxTS[i] is the CloneTS of node i (i.e. the
// moment node i was forked off node i-1). Index 0 holds the LCA's
// own CloneTS, which is unused for diff purposes — the LCA's own
// mutation window always starts at its creation commit TS instead.
//
// lcaTableId == 0 means "no LCA" (two unrelated tables, or
// snapshot-only diff on a single table without branch lineage).
//
// Running example. Tree (depth 4, 19 nodes, 10 leaves):
//
//	          t0
//	       /   |   \
//	     t1   t2   t3
//	    /  \   |   /  \
//	  t4   t5 t6  t7   t8
//	 / \   /\ /\  /\   /\
//	t9 t10 ... ... ... t18
//
// For `data branch diff t9 against t0`:
//
//	pathFromLCAToTar  = [t0, t1, t4, t9]
//	pathFromLCAToBase = [t0]
//
// For `data branch diff t9 against t11` (t11 sits under t5):
//
//	pathFromLCAToTar  = [t1, t4, t9]
//	pathFromLCAToBase = [t1, t5, t11]
//
// For `data branch diff t9 against t13` (t13 sits under t2→t6):
//
//	pathFromLCAToTar  = [t0, t1, t4, t9]
//	pathFromLCAToBase = [t0, t2, t6, t13]
type branchMetaInfo struct {
	tarPathStartsAtFork bool
	lcaTableId          uint64
	restoredPick        *restoredPickCollection

	pathFromLCAToTar   []uint64
	pathFromLCAToTarTS []types.TS
	// LineageOnly[i] marks an ALTER copy-and-swap edge into path[i]. Such
	// edges split physical collection ranges but do not represent a branch
	// fork for LCA probing/conflict semantics.
	pathFromLCAToTarLineageOnly  []bool
	pathFromLCAToBase            []uint64
	pathFromLCAToBaseTS          []types.TS
	pathFromLCAToBaseLineageOnly []bool
}

func (m *branchMetaInfo) hasSharedCollectionHistory() bool {
	return m.hasLCA() && m.restoredPick == nil
}

// hasLCA reports whether tar and base share a common ancestor in the
// branch DAG.
func (m *branchMetaInfo) hasLCA() bool {
	return m.lcaTableId != 0
}

func firstDataBranchForkIndex(lineageOnly []bool, pathLen int) (int, bool) {
	for i := 1; i < pathLen; i++ {
		if i < len(lineageOnly) && lineageOnly[i] {
			continue
		}
		return i, true
	}
	return 0, false
}

func firstDataBranchForkTS(pathTS []types.TS, lineageOnly []bool) (types.TS, bool) {
	if i, ok := firstDataBranchForkIndex(lineageOnly, len(pathTS)); ok {
		return pathTS[i], true
	}
	return types.TS{}, false
}

// lcaProbeSnapshot is the shared baseline used to open the LCA relation.
func (m *branchMetaInfo) lcaProbeSnapshot(tarSP, baseSP types.TS) types.TS {
	probe, _ := m.lcaProbeSnapshots(tarSP, baseSP, false)
	return probe
}

// lcaProbeAnchors anchors each side at its first branch fork, or its
// endpoint snapshot if it observes the LCA directly (possibly through ALTER
// generations).
func (m *branchMetaInfo) lcaProbeAnchors(tarSP, baseSP types.TS) (tarAnchor, baseAnchor types.TS, bothForked bool) {
	tarAnchor, tarForked := firstDataBranchForkTS(m.pathFromLCAToTarTS, m.pathFromLCAToTarLineageOnly)
	baseAnchor, baseForked := firstDataBranchForkTS(m.pathFromLCAToBaseTS, m.pathFromLCAToBaseLineageOnly)
	if !tarForked {
		tarAnchor = tarSP
	}
	if !baseForked {
		baseAnchor = baseSP
	}
	return tarAnchor, baseAnchor, tarForked && baseForked
}

// lcaProbeSnapshots uses the earlier observation as the shared baseline.
// Both sides resolve tombstones against the LCA at that baseline: a side
// that forked later inherited every LCA write after the earlier fork, and
// its deletes/updates of rows the other side still sees can only be
// classified against the state both sides shared.
func (m *branchMetaInfo) lcaProbeSnapshots(
	tarSP, baseSP types.TS, preservePickConflicts bool,
) (tarProbe, baseProbe types.TS) {
	tarAnchor, baseAnchor, bothForked := m.lcaProbeAnchors(tarSP, baseSP)
	// For sibling PICK, each side's conflict baseline includes the state it
	// inherited at its own fork. With an ancestor operand both probes must
	// honor the shared baseline, including an endpoint older than the fork.
	if preservePickConflicts && bothForked {
		return tarAnchor, baseAnchor
	}
	if tarAnchor.LT(&baseAnchor) {
		return tarAnchor, tarAnchor
	}
	return baseAnchor, baseAnchor
}

// lcaProbeTableIDs pairs the sibling PICK snapshots with their fork parents.
func (m *branchMetaInfo) lcaProbeTableIDs(preservePickConflicts bool) (tarTableID, baseTableID uint64) {
	tarTableID, baseTableID = m.lcaTableId, m.lcaTableId
	if preservePickConflicts {
		tarIdx, tarForked := firstDataBranchForkIndex(m.pathFromLCAToTarLineageOnly, len(m.pathFromLCAToTarTS))
		baseIdx, baseForked := firstDataBranchForkIndex(m.pathFromLCAToBaseLineageOnly, len(m.pathFromLCAToBaseTS))
		if tarForked && baseForked {
			if tarIdx > 0 && tarIdx-1 < len(m.pathFromLCAToTar) {
				tarTableID = m.pathFromLCAToTar[tarIdx-1]
			}
			if baseIdx > 0 && baseIdx-1 < len(m.pathFromLCAToBase) {
				baseTableID = m.pathFromLCAToBase[baseIdx-1]
			}
		}
	}
	return tarTableID, baseTableID
}

// lcaStartFromVisibility uses an already opened physical ancestor to bound
// its creation commit. A valid proof must precede both sides' probe and
// collection bounds so substituting it preserves their change windows.
func (m *branchMetaInfo) lcaStartFromVisibility(
	tarSP, baseSP, tarAncestorSP, baseAncestorSP types.TS,
) types.TS {
	oldestProbe := m.lcaProbeSnapshot(tarSP, baseSP)
	for _, visibleAt := range [...]types.TS{tarAncestorSP, baseAncestorSP} {
		// A side without a fork clamps the other side's LCA history at
		// its endpoint snapshot, even when its probe uses the other fork.
		if visibleAt.IsEmpty() || visibleAt.GT(&oldestProbe) ||
			visibleAt.GT(&tarSP) || visibleAt.GT(&baseSP) {
			continue
		}
		// A physical ALTER transition can end the ancestor's collection
		// window earlier than the first logical fork.
		if (len(m.pathFromLCAToTarTS) > 1 && visibleAt.GT(&m.pathFromLCAToTarTS[1])) ||
			(len(m.pathFromLCAToBaseTS) > 1 && visibleAt.GT(&m.pathFromLCAToBaseTS[1])) {
			continue
		}
		return visibleAt
	}
	return types.TS{}
}

type tableStuff struct {
	tarRel   engine.Relation
	baseRel  engine.Relation
	tarSnap  *plan.Snapshot
	baseSnap *plan.Snapshot

	lcaRel engine.Relation
	// lcaProbeTableId is nonzero when the probe reads a different physical
	// generation of the LCA than lcaRel (sibling PICK across COPY ALTER).
	lcaProbeTableId uint64
	// lcaStart bounds LCA collection by its creation commit or a snapshot
	// that proves the same physical table existed before collection begins.
	lcaStart          types.TS
	lcaHasZeroHistory bool
	pickSourceBefore  pickSourceBefore

	def struct {
		colNames      []string     // all columns
		colTypes      []types.Type // all columns
		visibleIdxes  []int
		writableIdxes []int
		pkColIdx      int
		pkSeqnum      int   // physical column seqnum for PK (for ZoneMap lookup)
		pkIsSortKey   bool  // object-level sort-key ZoneMap has PK semantics
		pkColIdxes    []int // expanded pk columns
		pkKind        int

		commonIdxes         []int    // indices of common columns (target data-batch ordering)
		commonVisibleIdxes  []int    // user-visible subset of commonIdxes for DIFF and row identity
		commonWritableIdxes []int    // destination-writable subset of commonVisibleIdxes for apply
		tarOnlyIdxes        []int    // indices of target-only columns (target data-batch ordering)
		baseColToTarIdx     []int    // for base batch Vec[i+1], the target column index, or -1
		baseColNames        []string // target data column index to lineage-resolved base name
		lcaColNames         []string // target data column index to lineage-resolved LCA name
		// Per-side names at each side's fork parent; sibling PICK probes each
		// side's own fork generation with them.
		tarLCAColNames  []string
		baseLCAColNames []string
		// indexedSpecialUpdateIdxes are special writable columns that belong to
		// a unique secondary index. MatrixOne rejects assigning those columns in
		// ON DUPLICATE KEY UPDATE, so changed values use a native UPDATE instead.
		indexedSpecialUpdateIdxes []int
	}

	worker               *ants.Pool
	hashmapAllocator     *branchHashmapAllocator
	maxTombstoneBatchCnt int
	// lcaReaderProbeMode is shared across copies of tableStuff in a single diff
	// request. When enabled, LCA probing skips SQL and directly uses reader
	// fallback.
	lcaReaderProbeMode *atomic.Bool

	retPool *retBatchList

	bufPool *sync.Pool
}

// resolvedSnapshots returns the effective per-side snapshot timestamps:
// the snapshot bound to {tar,base}Snap when present, otherwise the
// session's transaction snapshot. Centralized here so every call site
// (decideCollectRange, diffOnBase, hashDiffIfHasLCA) uses the exact
// same derivation.
// lcaProbeTableID is the physical table the LCA probe reads.
func (t tableStuff) lcaProbeTableID(ctx context.Context) uint64 {
	if t.lcaProbeTableId != 0 {
		return t.lcaProbeTableId
	}
	if t.lcaRel != nil {
		return t.lcaRel.GetTableID(ctx)
	}
	return 0
}

func (t *tableStuff) resolvedSnapshots(ses *Session) (tarSP, baseSP types.TS) {
	tarSP = types.TimestampToTS(ses.GetTxnHandler().GetTxn().SnapshotTS())
	baseSP = tarSP
	if t.tarSnap != nil && t.tarSnap.TS != nil {
		tarSP = types.TimestampToTS(*t.tarSnap.TS)
	}
	if t.baseSnap != nil && t.baseSnap.TS != nil {
		baseSP = types.TimestampToTS(*t.baseSnap.TS)
	}
	return
}

type batchWithKind struct {
	name       string
	kind       string
	side       int
	fromUpdate bool
	// requiresNativeUpdate marks an update whose changed special column is
	// part of a unique secondary index. It must bypass the staged ODKU path.
	requiresNativeUpdate bool
	restoreMissing       bool
	// hasReplacement marks a preserved PICK conflict whose source side emitted
	// a row to replace the destination conflict victim.
	hasReplacement bool
	batch          *batch.Batch
}

type emitFunc func(batchWithKind) (stop bool, err error)

type retBatchList struct {
	mu sync.Mutex
	// 0: data
	// 1: tombstone
	dList []*batch.Batch
	tList []*batch.Batch

	pinned map[*batch.Batch]struct{}

	dataVecCnt    int
	tombVecCnt    int
	dataTypes     []types.Type
	tombstoneType types.Type
	tombRowIDType types.Type
	tombKeyType   types.Type
}

type compositeOption struct {
	merge                 bool
	conflictOpt           *tree.ConflictOpt
	outputSQL             bool
	expandUpdate          bool
	preservePickConflicts bool
}
