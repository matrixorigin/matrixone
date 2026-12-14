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

package databranchutils

import (
	"os"
	"os/exec"
	"runtime/debug"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
)

func TestDAGFunctionality(t *testing.T) {

	// --- Test Setup: Define a complex graph with multiple trees (a forest) ---
	// A PTableID of 0 is used to signify a root node.
	//
	// The graph structure being tested remains the same:
	// Tree 1 (Root 100)      Tree 2 (Root 200)      Tree 3 (Root 300)   Tree 4 (Root 400)
	//
	//          100                    200                    300                 400
	//      /    |    \              /      \                  |
	//       110    120   130         210    220              301
	//   /   \       |               |                        |
	// 111   112    121             211                       302
	//           |
	//          1121
	//
	rows := []DataBranchMetadata{
		// Tree 1
		{TableID: 100, PTableID: 0}, // PTableID: 0 indicates a root node
		{TableID: 110, PTableID: 100},
		{TableID: 120, PTableID: 100},
		{TableID: 130, PTableID: 100},
		{TableID: 111, PTableID: 110},
		{TableID: 112, PTableID: 110},
		{TableID: 121, PTableID: 120},
		{TableID: 1121, PTableID: 112},

		// Tree 2
		{TableID: 200, PTableID: 0}, // PTableID: 0 indicates a root node
		{TableID: 210, PTableID: 200},
		{TableID: 220, PTableID: 200},
		{TableID: 211, PTableID: 210},

		// Tree 3 (A simple chain)
		{TableID: 300, PTableID: 0}, // PTableID: 0 indicates a root node
		{TableID: 301, PTableID: 300},
		{TableID: 302, PTableID: 301},

		// Tree 4 (Isolated node)
		{TableID: 400, PTableID: 0}, // PTableID: 0 indicates a root node
	}

	// Assuming your newDAG function has been updated to handle PTableID=0 as a root.
	dag := NewDAG(rows)

	// Sub-test for node existence
	t.Run("Node Existence Checks", func(t *testing.T) {
		if !dag.Exists(1121) {
			t.Error("Expected node 1121 to exist, but it doesn't")
		}
		if !dag.Exists(100) {
			t.Error("Expected root node 100 to exist, but it doesn't")
		}
		if !dag.Exists(400) {
			t.Error("Expected isolated node 400 to exist, but it doesn't")
		}
		if dag.Exists(9999) {
			t.Error("Expected node 9999 to not exist, but it does")
		}
	})

	t.Run("Parent Checks", func(t *testing.T) {
		if !dag.HasParent(111) {
			t.Error("Expected node 111 to have a parent")
		}
		if dag.HasParent(100) {
			t.Error("Expected root node 100 to have no parent")
		}
		if dag.HasParent(9999) {
			t.Error("Expected unknown node 9999 to report no parent")
		}
	})

	// Sub-test for LCA logic - no changes needed here as it tests the final graph structure.
	t.Run("Lowest Common Ancestor Checks", func(t *testing.T) {
		testCases := []struct {
			name     string
			id1, id2 uint64
			wantLCA  uint64
			wantTS1  uint64
			wantTS2  uint64
			wantOK   bool
		}{
			// --- Scenarios within a single complex tree (Tree 1) ---
			{
				name: "Sibling nodes",
				id1:  111, id2: 112,
				wantLCA: 110, wantTS1: 111, wantTS2: 112, wantOK: true,
			},
			{
				name: "Cousin nodes in different branches",
				id1:  111, id2: 121,
				wantLCA: 100, wantTS1: 110, wantTS2: 120, wantOK: true,
			},
			{
				name: "Nodes at different depths",
				id1:  111, id2: 1121,
				wantLCA: 110, wantTS1: 111, wantTS2: 112, wantOK: true,
			},
			{
				name: "Direct ancestor case",
				id1:  110, id2: 1121,
				wantLCA: 110, wantTS1: 110, wantTS2: 112, wantOK: true,
			},
			{
				name: "Root is the direct ancestor",
				id1:  100, id2: 121,
				wantLCA: 100, wantTS1: 100, wantTS2: 120, wantOK: true,
			},

			// --- Scenarios involving multiple trees (Forest) ---
			{
				name: "Nodes in two different trees",
				id1:  111, id2: 211,
				wantOK: false,
			},
			{
				name: "Node from a tree and a chain-like tree",
				id1:  121, id2: 302,
				wantOK: false,
			},
			{
				name: "Node from a tree and an isolated node",
				id1:  220, id2: 400,
				wantOK: false,
			},
			{
				name: "Two different root nodes",
				id1:  100, id2: 200,
				wantOK: false,
			},

			// --- Boundary and Edge Cases ---
			{
				name: "Query with the same node",
				id1:  121, id2: 121,
				wantLCA: 121, wantTS1: 121, wantTS2: 121, wantOK: true,
			},
			{
				name: "Query in a chain-like tree",
				id1:  300, id2: 302,
				wantLCA: 300, wantTS1: 300, wantTS2: 301, wantOK: true,
			},
			{
				name: "One node does not exist",
				id1:  111, id2: 9999,
				wantOK: false,
			},
			{
				name: "Both nodes do not exist",
				id1:  8888, id2: 9999,
				wantOK: false,
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				lcaID, childID1, childID2, ok := dag.FindLCA(tc.id1, tc.id2)

				if ok != tc.wantOK {
					t.Fatalf("FindLCA(%d, %d): expected ok=%v, got ok=%v", tc.id1, tc.id2, tc.wantOK, ok)
				}

				// If we expected success, check all values
				if tc.wantOK {
					if lcaID != tc.wantLCA {
						t.Errorf("FindLCA(%d, %d): wrong LCA ID. got=%d, want=%d", tc.id1, tc.id2, lcaID, tc.wantLCA)
					}
					if childID1 != tc.wantTS1 {
						t.Errorf("FindLCA(%d, %d): wrong child table ID1. got=%d, want=%d", tc.id1, tc.id2, childID1, tc.wantTS1)
					}
					if childID2 != tc.wantTS2 {
						t.Errorf("FindLCA(%d, %d): wrong child table ID2. got=%d, want=%d", tc.id1, tc.id2, childID2, tc.wantTS2)
					}
				}
			})
		}
	})
}

func TestPathFromRoot(t *testing.T) {
	dag := NewDAG([]DataBranchMetadata{
		{TableID: 2, PTableID: 1, CloneTS: 20},
		{TableID: 3, PTableID: 2, CloneTS: 30},
	})

	ids, cloneTSs, ok := dag.PathFromRoot(3)
	if !ok || len(ids) != 3 || ids[0] != 1 || ids[1] != 2 || ids[2] != 3 {
		t.Fatalf("unexpected root path: ids=%v ok=%v", ids, ok)
	}
	if len(cloneTSs) != 3 || cloneTSs[0] != 0 || cloneTSs[1] != 20 || cloneTSs[2] != 30 {
		t.Fatalf("unexpected clone timestamps: %v", cloneTSs)
	}

	_, _, ok = dag.PathFromRoot(99)
	if ok {
		t.Fatal("missing node unexpectedly had a root path")
	}
}

func TestComputeAlterLineageCompactionPlan(t *testing.T) {
	dag := NewBranchReclaimDag([]DataBranchMetadata{
		{TableID: 2, PTableID: 1, CloneTS: 100, Level: "alter"},
		{TableID: 3, PTableID: 2, CloneTS: 200, Level: "alter"},
	})
	edges := map[uint64]HistoricalLineageEdge{
		2: {
			ChildTableID:  2,
			ParentTableID: 1,
			CloneTS:       100,
			AccountName:   "acc",
			DatabaseName:  "db",
			TableName:     "t",
		},
		3: {
			ChildTableID:  3,
			ParentTableID: 2,
			CloneTS:       200,
			AccountName:   "acc",
			DatabaseName:  "db",
			TableName:     "t",
		},
	}

	require.Equal(t,
		AlterLineageCompactionPlan{
			TableIDs:      []uint64{2, 3},
			SnapshotNames: []string{"__mo_branch_2", "__mo_branch_3"},
		},
		ComputeAlterLineageCompactionPlan(dag, edges, nil),
	)

	sources := []HistoricalSource{{
		Level:        "table",
		AccountName:  "acc",
		DatabaseName: "db",
		TableName:    "t",
		OldestTS:     150,
	}}
	require.Equal(t,
		AlterLineageCompactionPlan{
			TableIDs:      []uint64{2},
			SnapshotNames: []string{"__mo_branch_2"},
		},
		ComputeAlterLineageCompactionPlan(dag, edges, sources),
	)
}

func TestComponentHasLiveLogicalBranch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start uint64
		rows  []DataBranchMetadata
		want  bool
	}{
		{
			name:  "historical ALTER generations only",
			start: 3,
			rows: []DataBranchMetadata{
				{TableID: 2, PTableID: 1, Level: AlterLineageLevel},
				{TableID: 3, PTableID: 2, Level: AlterLineageLevel},
			},
		},
		{
			name:  "live logical branch",
			start: 2,
			rows: []DataBranchMetadata{
				{TableID: 2, PTableID: 1, Level: "table"},
			},
			want: true,
		},
		{
			name:  "logical ownership inherited through ALTER",
			start: 3,
			rows: []DataBranchMetadata{
				{TableID: 2, PTableID: 1, Level: "table", TableDeleted: true},
				{TableID: 3, PTableID: 2, Level: "alter:table"},
			},
			want: true,
		},
		{
			name:  "live logical sibling across ancestor",
			start: 3,
			rows: []DataBranchMetadata{
				{TableID: 2, PTableID: 1, Level: "table"},
				{TableID: 3, PTableID: 1, Level: AlterLineageLevel},
			},
			want: true,
		},
		{
			name:  "deleted logical sibling",
			start: 3,
			rows: []DataBranchMetadata{
				{TableID: 2, PTableID: 1, Level: "table", TableDeleted: true},
				{TableID: 3, PTableID: 1, Level: AlterLineageLevel},
			},
		},
		{
			name:  "historical ALTER cycle",
			start: 1,
			rows: []DataBranchMetadata{
				{TableID: 1, PTableID: 2, Level: AlterLineageLevel},
				{TableID: 2, PTableID: 1, Level: AlterLineageLevel},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dag := NewBranchReclaimDag(tc.rows)
			require.Equal(t, tc.want, dag.ComponentHasLiveLogicalBranch(tc.start))
		})
	}
}

func TestComponentHasAlterLineageKeepsUnrelatedComponentsIndependent(t *testing.T) {
	dag := NewBranchReclaimDag([]DataBranchMetadata{
		{TableID: 1, Level: "table"},
		{TableID: 2, PTableID: 1, Level: "table"},
		{TableID: 3, PTableID: 1, Level: AlterLineageLevel},
		{TableID: 10, Level: "table"},
		{TableID: 11, PTableID: 10, Level: "table"},
	})
	require.True(t, dag.ComponentHasAlterLineage(2))
	require.False(t, dag.ComponentHasAlterLineage(11))
	require.False(t, dag.ComponentHasAlterLineage(99))
	require.True(t, dag.ComponentsHaveAlterLineage([]uint64{10, 11, 2, 3}))
	require.False(t, dag.ComponentsHaveAlterLineage([]uint64{10, 11}))
	require.ElementsMatch(t, []uint64{1, 2, 3}, dag.ComponentIDs(2))
	require.ElementsMatch(t, []uint64{10, 11}, dag.ComponentIDs(11))
	require.ElementsMatch(t, []uint64{1, 2, 3, 10, 11}, dag.ComponentsIDs([]uint64{2, 3, 11}))
}

func TestComputeAlterLineageCompactionPlanReclaimsDeletedRebuildGenerations(t *testing.T) {
	rows := []DataBranchMetadata{
		{TableID: 2, PTableID: 1, CloneTS: 100, Level: "alter", TableDeleted: true},
		{TableID: 3, PTableID: 2, CloneTS: 200, Level: TruncateLineageLevel},
	}
	edges := map[uint64]HistoricalLineageEdge{
		2: {ChildTableID: 2, ParentTableID: 1, CloneTS: 100},
		3: {ChildTableID: 3, ParentTableID: 2, CloneTS: 200},
	}

	require.Equal(t,
		AlterLineageCompactionPlan{
			TableIDs:      []uint64{2, 3},
			SnapshotNames: []string{"__mo_branch_2", "__mo_branch_3"},
		},
		ComputeAlterLineageCompactionPlan(NewBranchReclaimDag(rows), edges, nil),
	)

	// Plain DROP can reclaim both snapshots while a user snapshot still owns
	// the history. After that owner disappears, the deleted metadata rows
	// must remain reclaimable even though their matching edges are gone.
	rows[1].TableDeleted = true
	require.Equal(t,
		AlterLineageCompactionPlan{
			TableIDs:      []uint64{2, 3},
			SnapshotNames: []string{"__mo_branch_2", "__mo_branch_3"},
		},
		ComputeAlterLineageCompactionPlan(NewBranchReclaimDag(rows), nil, nil),
	)

	covered := []HistoricalSource{{Level: "table", ObjectID: 1, OldestTS: 50}}
	require.Empty(t,
		ComputeAlterLineageCompactionPlan(NewBranchReclaimDag(rows), nil, covered).TableIDs,
		"the dropped current table's historical owner must retain orphaned metadata until owner deletion",
	)
}

func TestComputeAlterLineageCompactionPlanScopeAndOwners(t *testing.T) {
	baseRows := []DataBranchMetadata{
		{TableID: 2, PTableID: 1, CloneTS: 100, Level: "alter"},
	}
	edges := map[uint64]HistoricalLineageEdge{
		2: {
			ChildTableID:  2,
			ParentTableID: 1,
			CloneTS:       100,
			AccountName:   "acc",
			DatabaseName:  "db",
			TableName:     "t",
		},
	}

	for _, source := range []HistoricalSource{
		{Level: "cluster", OldestTS: 100},
		{Level: "account", AccountName: "acc", OldestTS: 100},
		{Level: "database", AccountName: "acc", DatabaseName: "db", OldestTS: 100},
		{Level: "table", AccountName: "acc", DatabaseName: "db", TableName: "t", OldestTS: 100},
		{Level: "table", AccountName: "acc", DatabaseName: "db", TableName: "renamed", ObjectID: 1, OldestTS: 100},
		{Level: "table", AccountName: "acc", DatabaseName: "db", TableName: "t", ObjectID: 999, OldestTS: 100},
	} {
		plan := ComputeAlterLineageCompactionPlan(
			NewBranchReclaimDag(baseRows), edges, []HistoricalSource{source},
		)
		require.Empty(t, plan.TableIDs, "covering source %+v must retain the edge", source)
	}

	uncovered := []HistoricalSource{
		{Level: "account", AccountName: "other", OldestTS: 0},
		{Level: "database", AccountName: "acc", DatabaseName: "other", OldestTS: 0},
		{Level: "table", AccountName: "acc", DatabaseName: "db", TableName: "t", OldestTS: 101},
	}
	plan := ComputeAlterLineageCompactionPlan(
		NewBranchReclaimDag(baseRows), edges, uncovered,
	)
	require.Equal(t, []uint64{2}, plan.TableIDs)

	withLiveLogicalSibling := NewBranchReclaimDag(append(baseRows,
		DataBranchMetadata{TableID: 4, PTableID: 1, CloneTS: 90, Level: "table"},
	))
	plan = ComputeAlterLineageCompactionPlan(withLiveLogicalSibling, edges, nil)
	require.Empty(t, plan.TableIDs)

	withDeletedLogicalSibling := NewBranchReclaimDag(append(baseRows,
		DataBranchMetadata{
			TableID: 4, PTableID: 1, CloneTS: 90, Level: "table", TableDeleted: true,
		},
	))
	plan = ComputeAlterLineageCompactionPlan(withDeletedLogicalSibling, edges, nil)
	require.Equal(t, []uint64{2}, plan.TableIDs)

	// ALTER preserves the logical owner's level after the prefix. Once the
	// copy-and-swap drops the old physical table, this live alter:table row is
	// the only remaining representation of the logical branch and must keep
	// the lineage component alive.
	withInheritedLogicalOwner := NewBranchReclaimDag([]DataBranchMetadata{
		{TableID: 2, PTableID: 1, CloneTS: 100, Level: "table", TableDeleted: true},
		{TableID: 3, PTableID: 2, CloneTS: 200, Level: "alter:table"},
	})
	inheritedEdges := map[uint64]HistoricalLineageEdge{
		3: {
			ChildTableID: 3, ParentTableID: 2, CloneTS: 200,
			AccountName: "acc", DatabaseName: "db", TableName: "t",
		},
	}
	plan = ComputeAlterLineageCompactionPlan(withInheritedLogicalOwner, inheritedEdges, nil)
	require.Empty(t, plan.TableIDs)

	plan = ComputeAlterLineageCompactionPlan(NewBranchReclaimDag(baseRows), nil, nil)
	require.Empty(t, plan.TableIDs, "missing identity must be retained conservatively")
}

func TestComputeAlterLineageCompactionPlanTableOwnerSurvivesRename(t *testing.T) {
	dag := NewBranchReclaimDag([]DataBranchMetadata{
		{TableID: 2, PTableID: 1, CloneTS: 100, Level: "alter"},
		{TableID: 3, PTableID: 2, CloneTS: 200, Level: "alter"},
	})
	edges := map[uint64]HistoricalLineageEdge{
		2: {
			ChildTableID: 2, ParentTableID: 1, CloneTS: 100,
			AccountName: "acc", DatabaseName: "db", TableName: "before_rename",
		},
		3: {
			ChildTableID: 3, ParentTableID: 2, CloneTS: 200,
			AccountName: "acc", DatabaseName: "db", TableName: "after_rename",
		},
	}
	source := HistoricalSource{
		Level: "table", AccountName: "acc", DatabaseName: "db",
		TableName: "before_rename", ObjectID: 1, OldestTS: 50,
	}

	plan := ComputeAlterLineageCompactionPlan(dag, edges, []HistoricalSource{source})
	require.Empty(t, plan.TableIDs,
		"the source object owns the component, including the newer edge across rename")
}

func TestComputeAlterLineageCompactionPlanCycleSafe(t *testing.T) {
	dag := NewBranchReclaimDag([]DataBranchMetadata{
		{TableID: 1, PTableID: 2, CloneTS: 100, Level: "alter"},
		{TableID: 2, PTableID: 1, CloneTS: 200, Level: "alter"},
	})
	edges := map[uint64]HistoricalLineageEdge{
		1: {ChildTableID: 1, ParentTableID: 2, CloneTS: 100},
		2: {ChildTableID: 2, ParentTableID: 1, CloneTS: 200},
	}

	plan := ComputeAlterLineageCompactionPlan(dag, edges, nil)
	require.Equal(t, []uint64{1, 2}, plan.TableIDs)
	require.Equal(t, []string{"__mo_branch_1", "__mo_branch_2"}, plan.SnapshotNames)
}

func BenchmarkComputeAlterLineageCompactionPlan2049(b *testing.B) {
	const rowCount = 2049
	rows := make([]DataBranchMetadata, rowCount)
	for i := range rows {
		rows[i] = DataBranchMetadata{
			TableID:      uint64(i + 1),
			CloneTS:      1,
			Creator:      uint64(catalog.System_Account),
			Level:        AlterLineageLevel,
			TableDeleted: true,
		}
	}
	dag := NewBranchReclaimDag(rows)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		plan := ComputeAlterLineageCompactionPlan(dag, nil, nil)
		if len(plan.TableIDs) != rowCount {
			b.Fatalf("got %d compactable rows, want %d", len(plan.TableIDs), rowCount)
		}
	}
}

func TestPitrRetentionLowerBound(t *testing.T) {
	now := time.Date(2026, time.July, 17, 12, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		length int
		unit   string
		want   time.Time
	}{
		{length: 2, unit: "h", want: now.Add(-2 * time.Hour)},
		{length: 2, unit: "d", want: now.AddDate(0, 0, -2)},
		{length: 2, unit: "mo", want: now.AddDate(0, -2, 0)},
		{length: 2, unit: "y", want: now.AddDate(-2, 0, 0)},
	} {
		got, err := PitrRetentionLowerBound(now, tc.length, tc.unit)
		require.NoError(t, err)
		require.Equal(t, tc.want.UnixNano(), got)
	}

	_, err := PitrRetentionLowerBound(now, 1, "week")
	require.Error(t, err)
	_, err = PitrRetentionLowerBound(now, 0, "h")
	require.Error(t, err)
	_, err = PitrRetentionLowerBound(now, 101, "h")
	require.Error(t, err)

	for _, tc := range []struct {
		name string
		now  time.Time
		want time.Time
	}{
		{
			name: "May 31 clamps to April 30",
			now:  time.Date(2025, time.May, 31, 12, 0, 0, 123456789, time.UTC),
			want: time.Date(2025, time.April, 30, 12, 0, 0, 123456789, time.UTC),
		},
		{
			name: "March 31 clamps to February 28",
			now:  time.Date(2025, time.March, 31, 12, 0, 0, 0, time.UTC),
			want: time.Date(2025, time.February, 28, 12, 0, 0, 0, time.UTC),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := PitrRetentionLowerBound(tc.now, 1, "mo")
			require.NoError(t, err)
			require.Equal(t, tc.want.UnixNano(), got)
		})
	}

	leapDay := time.Date(2024, time.February, 29, 12, 0, 0, 0, time.UTC)
	got, err := PitrRetentionLowerBound(leapDay, 1, "y")
	require.NoError(t, err)
	require.Equal(t, time.Date(2023, time.February, 28, 12, 0, 0, 0, time.UTC).UnixNano(), got)
}

func TestPitrRetentionRangeDoesNotExpand(t *testing.T) {
	for _, tc := range []struct {
		name          string
		currentLength int
		currentUnit   string
		nextLength    int
		nextUnit      string
		want          bool
	}{
		{name: "same unit equal", currentLength: 2, currentUnit: "h", nextLength: 2, nextUnit: "h", want: true},
		{name: "same unit shrink", currentLength: 2, currentUnit: "h", nextLength: 1, nextUnit: "h", want: true},
		{name: "same unit expand", currentLength: 1, currentUnit: "h", nextLength: 2, nextUnit: "h", want: false},
		{name: "fixed units equal", currentLength: 1, currentUnit: "d", nextLength: 24, nextUnit: "h", want: true},
		{name: "fixed units expand", currentLength: 23, currentUnit: "h", nextLength: 1, nextUnit: "d", want: false},
		{name: "calendar units equal", currentLength: 1, currentUnit: "y", nextLength: 12, nextUnit: "mo", want: true},
		{name: "calendar units shrink", currentLength: 13, currentUnit: "mo", nextLength: 1, nextUnit: "y", want: true},
		{name: "calendar units expand", currentLength: 11, currentUnit: "mo", nextLength: 1, nextUnit: "y", want: false},
		{name: "calendar to fixed always shrinks", currentLength: 1, currentUnit: "mo", nextLength: 28, nextUnit: "d", want: true},
		{name: "calendar to fixed can expand in February", currentLength: 1, currentUnit: "mo", nextLength: 29, nextUnit: "d", want: false},
		{name: "fixed to calendar can expand in leap year", currentLength: 100, currentUnit: "d", nextLength: 1, nextUnit: "y", want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := PitrRetentionRangeDoesNotExpand(
				tc.currentLength,
				tc.currentUnit,
				tc.nextLength,
				tc.nextUnit,
			)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	for _, tc := range []struct {
		currentLength int
		currentUnit   string
		nextLength    int
		nextUnit      string
	}{
		{currentLength: 0, currentUnit: "h", nextLength: 1, nextUnit: "h"},
		{currentLength: 1, currentUnit: "week", nextLength: 1, nextUnit: "h"},
		{currentLength: 1, currentUnit: "h", nextLength: 101, nextUnit: "h"},
		{currentLength: 1, currentUnit: "h", nextLength: 1, nextUnit: "week"},
	} {
		_, err := PitrRetentionRangeDoesNotExpand(
			tc.currentLength,
			tc.currentUnit,
			tc.nextLength,
			tc.nextUnit,
		)
		require.Error(t, err)
	}
}

func TestMergePitrRetentionRanges(t *testing.T) {
	for _, tc := range []struct {
		name          string
		currentLength int
		currentUnit   string
		nextLength    int
		nextUnit      string
		wantLength    int
		wantUnit      string
	}{
		{name: "preserve wider fixed range", currentLength: 2, currentUnit: "d", nextLength: 24, nextUnit: "h", wantLength: 2, wantUnit: "d"},
		{name: "adopt wider calendar range", currentLength: 28, currentUnit: "d", nextLength: 1, nextUnit: "mo", wantLength: 1, wantUnit: "mo"},
		{name: "month and thirty days need envelope", currentLength: 1, currentUnit: "mo", nextLength: 30, nextUnit: "d", wantLength: 31, wantUnit: "d"},
		{name: "two months and sixty days need envelope", currentLength: 2, currentUnit: "mo", nextLength: 60, nextUnit: "d", wantLength: 62, wantUnit: "d"},
		{name: "three months and ninety days need envelope", currentLength: 3, currentUnit: "mo", nextLength: 90, nextUnit: "d", wantLength: 93, wantUnit: "d"},
		{name: "fixed range covers calendar maximum", currentLength: 100, currentUnit: "d", nextLength: 3, nextUnit: "mo", wantLength: 100, wantUnit: "d"},
		{name: "year covers maximum fixed range", currentLength: 100, currentUnit: "d", nextLength: 1, nextUnit: "y", wantLength: 1, wantUnit: "y"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotLength, gotUnit, err := MergePitrRetentionRanges(
				tc.currentLength,
				tc.currentUnit,
				tc.nextLength,
				tc.nextUnit,
			)
			require.NoError(t, err)
			require.Equal(t, tc.wantLength, gotLength)
			require.Equal(t, tc.wantUnit, gotUnit)
		})
	}

	_, _, err := MergePitrRetentionRanges(0, "d", 1, "d")
	require.Error(t, err)
	_, _, err = MergePitrRetentionRanges(1, "d", 1, "week")
	require.Error(t, err)
}

func TestMergePitrRetentionRangesAlwaysCoversInputs(t *testing.T) {
	units := []string{"h", "d", "mo", "y"}
	for _, currentUnit := range units {
		for currentLength := 1; currentLength <= 100; currentLength++ {
			for _, nextUnit := range units {
				for nextLength := 1; nextLength <= 100; nextLength++ {
					mergedLength, mergedUnit, err := MergePitrRetentionRanges(
						currentLength,
						currentUnit,
						nextLength,
						nextUnit,
					)
					require.NoError(t, err)
					require.GreaterOrEqual(t, mergedLength, 1)
					require.LessOrEqual(t, mergedLength, 100)

					coversCurrent, err := PitrRetentionRangeDoesNotExpand(
						mergedLength,
						mergedUnit,
						currentLength,
						currentUnit,
					)
					require.NoError(t, err)
					coversNext, err := PitrRetentionRangeDoesNotExpand(
						mergedLength,
						mergedUnit,
						nextLength,
						nextUnit,
					)
					require.NoError(t, err)
					if !coversCurrent || !coversNext {
						t.Fatalf(
							"merged %d%s does not cover %d%s and %d%s",
							mergedLength,
							mergedUnit,
							currentLength,
							currentUnit,
							nextLength,
							nextUnit,
						)
					}
				}
			}
		}
	}
}

func TestMergePitrRetentionRangesCoversMonthEndPivots(t *testing.T) {
	mergedLength, mergedUnit, err := MergePitrRetentionRanges(1, "mo", 30, "d")
	require.NoError(t, err)
	require.Equal(t, 31, mergedLength)
	require.Equal(t, "d", mergedUnit)

	for _, pivot := range []time.Time{
		time.Date(2024, time.February, 29, 12, 0, 0, 0, time.UTC),
		time.Date(2025, time.January, 31, 12, 0, 0, 0, time.UTC),
		time.Date(2025, time.March, 28, 12, 0, 0, 0, time.UTC),
		time.Date(2025, time.March, 31, 12, 0, 0, 0, time.UTC),
		time.Date(2025, time.April, 30, 12, 0, 0, 0, time.UTC),
	} {
		mergedLower, err := PitrRetentionLowerBound(pivot, mergedLength, mergedUnit)
		require.NoError(t, err)
		monthLower, err := PitrRetentionLowerBound(pivot, 1, "mo")
		require.NoError(t, err)
		daysLower, err := PitrRetentionLowerBound(pivot, 30, "d")
		require.NoError(t, err)
		require.LessOrEqual(t, mergedLower, monthLower)
		require.LessOrEqual(t, mergedLower, daysLower)
	}
}

func TestBuildAlterLineageDeleteSQL(t *testing.T) {
	require.Equal(t,
		"delete from mo_catalog.mo_snapshots where kind = 'branch' and sname in ('__mo_branch_2','__mo_branch_3')",
		BuildAlterLineageSnapshotDeleteSQL([]string{"__mo_branch_2", "__mo_branch_3"}),
	)
	require.Equal(t,
		"delete from mo_catalog.mo_branch_metadata where table_id in (2,3) and (level = 'alter' or level like 'alter:%' or level = 'truncate' or level like 'truncate:%')",
		BuildAlterLineageMetadataDeleteSQL([]uint64{2, 3}),
	)
	require.Empty(t, BuildAlterLineageSnapshotDeleteSQL(nil))
	require.Empty(t, BuildAlterLineageMetadataDeleteSQL(nil))
	require.Equal(t,
		"delete from mo_catalog.mo_branch_metadata where table_id in (2,3) and table_deleted = true and (level != 'alter' and level not like 'alter:%' and level != 'truncate' and level not like 'truncate:%')",
		BuildBranchMetadataDeleteSQL([]uint64{2, 3}),
	)
	require.Empty(t, BuildBranchMetadataDeleteSQL(nil))
}

func TestComputeAccountBranchReclaimPlan(t *testing.T) {
	// The source table 1 is not itself a branch metadata row. The branch
	// chain is 1 -> 2 -> 3, where 2 belongs to account A and 3 belongs to
	// account C. Dropping A must retain 2 while C is live.
	rows := []DataBranchMetadata{
		{TableID: 2, PTableID: 1, Creator: 10, Level: "table", TableDeleted: true},
		{TableID: 3, PTableID: 2, Creator: 20, Level: "table", TableDeleted: false},
		{TableID: 4, PTableID: 99, Creator: 10, Level: "table", TableDeleted: true},
	}

	plan := ComputeAccountBranchReclaimPlan(NewBranchReclaimDag(rows), 10)
	require.Equal(t, []uint64{4}, plan.MetadataTableIDs)
	require.Equal(t, []string{"__mo_branch_4"}, plan.SnapshotNames)

	// Once C is dropped, its walk reaches the retained A edge. Both normal
	// edges are now reclaimable, but the unrelated A row 4 is not selected.
	rows[1].TableDeleted = true
	plan = ComputeAccountBranchReclaimPlan(NewBranchReclaimDag(rows), 20)
	require.Equal(t, []uint64{2, 3}, plan.MetadataTableIDs)
	require.Equal(t, []string{"__mo_branch_2", "__mo_branch_3"}, plan.SnapshotNames)

	// ALTER generations stay with the historical-lineage compactor even when
	// the surrounding logical branch is reclaimable.
	rows = []DataBranchMetadata{
		{TableID: 2, PTableID: 1, Creator: 20, Level: "table", TableDeleted: true},
		{TableID: 3, PTableID: 2, Creator: 20, Level: "alter", TableDeleted: true},
	}
	plan = ComputeAccountBranchReclaimPlan(NewBranchReclaimDag(rows), 20)
	require.Equal(t, []uint64{2}, plan.MetadataTableIDs)
	require.Equal(t, []string{"__mo_branch_2"}, plan.SnapshotNames)
}

func TestNewDAGCycle(t *testing.T) {
	const childEnv = "MO_TEST_NEW_DAG_CYCLE_CHILD"
	if os.Getenv(childEnv) == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestNewDAGCycle$")
		cmd.Env = append(os.Environ(), childEnv+"=1")
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("cyclic DAG construction failed: %v\n%s", err, output)
		}
	} else {
		// Keep a regression from exhausting the machine's full process stack.
		debug.SetMaxStack(256 << 10)
	}

	dag := NewDAG([]DataBranchMetadata{
		{TableID: 1, PTableID: 2},
		{TableID: 2, PTableID: 1},
		{TableID: 3, PTableID: 1},
	})
	if dag.HasParent(1) || dag.HasParent(2) {
		t.Fatal("nodes in a parent cycle must be detached from the cycle")
	}
	if !dag.HasParent(3) {
		t.Fatal("a non-cyclic descendant must retain its parent")
	}
	if lca, _, _, ok := dag.FindLCA(3, 1); !ok || lca != 1 {
		t.Fatalf("FindLCA(3, 1): got lca=%d ok=%v, want lca=1 ok=true", lca, ok)
	}
	if _, _, _, ok := dag.FindLCA(1, 2); ok {
		t.Fatal("detached cycle nodes must not report a common ancestor")
	}

	selfCycle := NewDAG([]DataBranchMetadata{{TableID: 4, PTableID: 4}})
	if selfCycle.HasParent(4) {
		t.Fatal("a self-parent node must be detached from itself")
	}

	const chainLength = 4096
	chain := make([]DataBranchMetadata, chainLength)
	chain[0] = DataBranchMetadata{TableID: 1}
	for i := 1; i < chainLength; i++ {
		chain[i] = DataBranchMetadata{TableID: uint64(i + 1), PTableID: uint64(i)}
	}
	deepDAG := NewDAG(chain)
	if lca, child, _, ok := deepDAG.FindLCA(1, chainLength); !ok || lca != 1 || child != 1 {
		t.Fatalf("deep-chain LCA: got lca=%d child=%d ok=%v", lca, child, ok)
	}
}

func TestTruncateLineageLevels(t *testing.T) {
	for _, tc := range []struct {
		level                   string
		alter, truncate, live   bool
		nextAlter, nextTruncate string
	}{
		{"", false, false, true, "alter", "truncate"},
		{"table", false, false, true, "alter:table", "truncate:table"},
		{"database", false, false, true, "alter:database", "truncate:database"},
		{"alter", true, false, false, "alter", "truncate"},
		{"truncate", false, true, false, "alter", "truncate"},
		{"alter:table", true, false, true, "alter:table", "truncate:table"},
		{"truncate:table", false, true, true, "alter:table", "truncate:table"},
		{"truncate:alter:table", false, true, true, "alter:table", "truncate:table"},
	} {
		t.Run(tc.level, func(t *testing.T) {
			require.Equal(t, tc.alter, IsAlterLineageLevel(tc.level))
			require.Equal(t, tc.truncate, IsTruncateLineageLevel(tc.level))
			require.Equal(t, tc.alter || tc.truncate, IsRebuildLineageLevel(tc.level))
			require.Equal(t, tc.live, IsLiveBranchLevel(tc.level))
			require.Equal(t, tc.nextAlter, NextAlterLineageLevel(tc.level))
			require.Equal(t, tc.nextTruncate, NextTruncateLineageLevel(tc.level))
		})
	}
}

func TestAlterLineageCompactionWithPartialCatalog(t *testing.T) {
	// 2 and 3 are siblings. Even without an edge row, 2's creator can
	// own a snapshot that needs 3. Component 4 is independent.
	dag := NewBranchReclaimDag([]DataBranchMetadata{
		{TableID: 2, PTableID: 1, Creator: 7, Level: "table", TableDeleted: true},
		{TableID: 3, PTableID: 1, Level: "alter"},
		{TableID: 4, PTableID: 9, Level: "alter"},
	})
	edges := map[uint64]HistoricalLineageEdge{
		3: {ChildTableID: 3, ParentTableID: 1, AccountName: "local"},
		4: {ChildTableID: 4, ParentTableID: 9, AccountName: "local"},
	}
	local := uint32(8)
	var reads []uint32
	owners := []LineageAccount{{7, "foreign"}, {8, "local"}}
	known := owners
	var historical []uint64
	reader := LineageSnapshotReader{
		LocalOnly: &local,
		Accounts: func(names []string, ids []uint32) ([]LineageAccount, error) {
			require.Equal(t, []string{"local"}, names)
			require.Equal(t, []uint32{7}, ids)
			return known, nil
		},
		Snapshots: func(id uint32) ([]HistoricalSource, error) {
			reads = append(reads, id)
			return nil, nil
		},
		Tables: func(sources []HistoricalSource, ids []uint64) ([]uint64, error) {
			if len(HistoricalSnapshotTableQueries(sources, ids, 0)) > 0 {
				historical = ids
			}
			return nil, nil
		},
	}
	ownerCut := HistoricalSource{Level: "account", ObjectID: 7, UserSnapshot: true}
	for _, tc := range []struct {
		name    string
		known   []LineageAccount
		sources []HistoricalSource
		keep    bool
	}{
		{"live foreign owner", owners, nil, true},
		{"dropped owner protected by sys", owners[1:], []HistoricalSource{ownerCut}, true},
		{"dropped owner with unresolved scope", owners[1:], []HistoricalSource{{Level: "database", ObjectID: 9, UserSnapshot: true}}, true},
		{"dropped owner without snapshots", owners[1:], nil, false},
		{"unrelated account snapshot", owners[1:], []HistoricalSource{{Level: "account", ObjectID: 9, UserSnapshot: true}}, false},
		{"unrelated PITR", owners[1:], []HistoricalSource{{Level: "database", ObjectID: 9}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			known, reads, historical = tc.known, nil, nil
			plan, err := CompleteAlterLineageCompactionPlan(dag, edges, tc.sources, reader)
			require.NoError(t, err)
			require.Equal(t, []uint32{8}, reads)
			require.Empty(t, historical)
			if tc.keep {
				require.Equal(t, []uint64{4}, plan.TableIDs)
				require.Equal(t, []string{BranchSnapshotName(4)}, plan.SnapshotNames)
			} else {
				require.Equal(t, []uint64{3, 4}, plan.TableIDs)
				require.Equal(t, []string{BranchSnapshotName(3), BranchSnapshotName(4)}, plan.SnapshotNames)
			}
		})
	}

	reader.LocalOnly = nil
	known, reads, historical = owners[1:], nil, nil
	plan, err := CompleteAlterLineageCompactionPlan(dag, edges, []HistoricalSource{ownerCut}, reader)
	require.NoError(t, err)
	require.Equal(t, []uint32{8}, reads)
	require.Equal(t, []uint64{2}, historical)
	require.Equal(t, []uint64{3, 4}, plan.TableIDs)
}

func TestAlterLineageCompactionReadsRelevantSnapshotScopes(t *testing.T) {
	ownerCut := HistoricalSource{Level: "account", AccountName: "branch_owner", ObjectID: 7, OldestTS: 40, UserSnapshot: true}
	foreignCut := HistoricalSource{Level: "account", AccountName: "other", ObjectID: 8, OldestTS: 41, UserSnapshot: true}
	clusterCut := HistoricalSource{Level: "cluster", OldestTS: 42, UserSnapshot: true}
	databaseCut := HistoricalSource{Level: "database", AccountName: "branch_owner", DatabaseName: "history", ObjectID: 9, OldestTS: 43, UserSnapshot: true}
	sources := []HistoricalSource{ownerCut, foreignCut, clusterCut, databaseCut}
	for _, tc := range []struct {
		name    string
		creator uint64
		scopes  []HistoricalSource
	}{
		{"known owner", 7, []HistoricalSource{ownerCut, clusterCut, databaseCut}},
		{"uncertain owner", 0, sources},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dag := NewBranchReclaimDag([]DataBranchMetadata{
				{TableID: 2, PTableID: 1, Creator: tc.creator, CloneTS: 10, Level: "table", TableDeleted: true},
				{TableID: 3, PTableID: 1, Creator: 11, CloneTS: 20, Level: "alter"},
			})
			edges := map[uint64]HistoricalLineageEdge{
				3: {ChildTableID: 3, ParentTableID: 1, CloneTS: 20, AccountName: "origin_owner"},
			}
			plan, err := CompleteAlterLineageCompactionPlan(dag, edges, sources, LineageSnapshotReader{
				Accounts: func([]string, []uint32) ([]LineageAccount, error) { return nil, nil },
				Tables: func(selected []HistoricalSource, tables []uint64) ([]uint64, error) {
					require.Equal(t, tc.scopes, selected)
					require.Equal(t, []uint64{2}, tables)
					return []uint64{2}, nil
				},
			})
			require.NoError(t, err)
			require.NotContains(t, plan.TableIDs, uint64(3), "the visible retired branch still needs its shared ALTER edge")
		})
	}
}
