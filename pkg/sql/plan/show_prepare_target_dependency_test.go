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

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

// showPrepareTargetDependency returns the catalog dependency that records the
// resolved SHOW target itself, or fails the test when the builder did not
// declare it (#33353, #33367).
func showPrepareTargetDependency(t *testing.T, p *Plan, objName string) *plan.ObjectRef {
	t.Helper()
	for _, dependency := range p.GetQuery().GetCatalogDependencies() {
		if dependency.GetObjName() == objName {
			return dependency
		}
	}
	t.Fatalf("prepared SHOW did not capture target %q; catalog dependencies: %v",
		objName, p.GetQuery().GetCatalogDependencies())
	return nil
}

// requireTargetDependencyCollected proves the captured target reaches the
// schemas PREPARE collects: through serialization and the same reset route
// buildPrepare uses, exactly as for prepared SHOW COLUMNS.
func requireTargetDependencyCollected(t *testing.T, mock *MockOptimizer, target *plan.ObjectRef, p *Plan) {
	t.Helper()
	require.Contains(t, objList(p), objSummary(target), "target missing from the built plan")
	data, err := p.Marshal()
	require.NoError(t, err)
	var decoded plan.Plan
	require.NoError(t, decoded.Unmarshal(data))
	schemas, _, err := ResetPreparePlan(&mock.ctxt, &decoded)
	require.NoError(t, err)
	require.Contains(t, schemas, target,
		"PREPARE must collect the SHOW target for EXECUTE-time invalidation")
}

func objList(p *Plan) []string {
	deps := p.GetQuery().GetCatalogDependencies()
	out := make([]string, 0, len(deps))
	for _, d := range deps {
		out = append(out, objSummary(d))
	}
	return out
}

func objSummary(d *plan.ObjectRef) string {
	if d == nil {
		return "<nil>"
	}
	return d.GetObjName()
}

// TestShowCreateTableTracksTargetDependency covers #33353: SHOW CREATE TABLE is
// rewritten into a literal SELECT that never scans the target, so without the
// builder-declared dependency a warmed prepared handle has nothing to
// invalidate against cross-session COPY ALTER.
func TestShowCreateTableTracksTargetDependency(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	def := mock.ctxt.tables["nation"]
	require.NotNil(t, def)
	def.DbId, def.TblId, def.Version = 42, 100, 7

	p, err := runOneStmt(mock, t, "show create table nation")
	require.NoError(t, err)
	target := showPrepareTargetDependency(t, p, "nation")
	require.Equal(t, int64(42), target.GetDb())
	require.Equal(t, int64(100), target.GetObj())
	require.Equal(t, int64(7), target.GetServer())
	require.Equal(t, int64(target.GetDb()), target.GetSchema(), "database identity must stay with the captured target")
	require.Nil(t, target.GetSnapshot(), "ordinary SHOW CREATE captures the live table, not history")
	requireTargetDependencyCollected(t, mock, target, p)
}

// TestShowCreateTableTracksForeignKeyParentDependency covers review
// 6098082745: the rendered REFERENCES clause resolves each foreign-key parent
// by its current identity, so PREPARE must also capture the parents. Without
// them, renaming a parent in another session keeps the warmed handle emitting
// the parent's stale spelling while a direct SHOW shows its current name.
// The fixture has two constraints on the same parent (deduplicated), and one
// self-reference that the child's own captured ref already covers.
func TestShowCreateTableTracksForeignKeyParentDependency(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	nation := mock.ctxt.tables["nation"]
	require.NotNil(t, nation)

	parentDef := DeepCopyTableDef(nation, true)
	parentDef.DbId, parentDef.TblId, parentDef.Version, parentDef.Name = 42, 100, 7, "fk_parent"
	childDef := DeepCopyTableDef(nation, true)
	childDef.DbId, childDef.TblId, childDef.Version, childDef.Name = 42, 200, 9, "fk_child"
	require.True(t, len(childDef.Cols) >= 2)
	fkCol, otherCol := childDef.Cols[0].ColId, childDef.Cols[1].ColId
	childDef.Fkeys = []*plan.ForeignKeyDef{
		{Name: "fk_p1", Cols: []uint64{fkCol}, ForeignCols: []uint64{childDef.Cols[0].ColId}, ForeignTbl: 100},
		{Name: "fk_p2", Cols: []uint64{otherCol}, ForeignCols: []uint64{childDef.Cols[0].ColId}, ForeignTbl: 100},
		{Name: "fk_self", Cols: []uint64{fkCol}, ForeignCols: []uint64{fkCol}, ForeignTbl: 0},
	}
	mock.ctxt.tables["fk_parent"] = parentDef
	mock.ctxt.objects["fk_parent"] = &plan.ObjectRef{SchemaName: "db", ObjName: "fk_parent", Db: 42, Schema: 42, Obj: 100}
	mock.ctxt.id2name[100] = "fk_parent"
	mock.ctxt.tables["fk_child"] = childDef
	mock.ctxt.objects["fk_child"] = &plan.ObjectRef{SchemaName: "db", ObjName: "fk_child", Db: 42, Schema: 42, Obj: 200}

	p, err := runOneStmt(mock, t, "show create table fk_child")
	require.NoError(t, err)
	target := showPrepareTargetDependency(t, p, "fk_child")
	require.Equal(t, int64(200), target.GetObj())

	deps := p.GetQuery().GetCatalogDependencies()
	var parentRefs []*plan.ObjectRef
	for _, d := range deps {
		if d.GetObjName() == "fk_parent" {
			parentRefs = append(parentRefs, d)
		}
	}
	require.Len(t, parentRefs, 1, "repeated parent keys must dedup to one captured ref; deps: %v", objList(p))
	parent := parentRefs[0]
	require.Equal(t, int64(42), parent.GetDb(), "canonical database identity of the referenced parent")
	require.Equal(t, int64(100), parent.GetObj(), "the parent identity the render resolves by ID")
	require.Equal(t, int64(7), parent.GetServer(), "the parent version drives revalidation after its metadata changes")
	require.Equal(t, int64(parent.GetDb()), parent.GetSchema())
	require.Nil(t, parent.GetSnapshot(), "an ordinary SHOW CREATE captures the live parent, not history")
	require.Len(t, deps, 2, "exactly the child and its parent: %v", objList(p))
}

// TestShowCreateViewTracksTargetDependency covers the view shape of #33353:
// SHOW CREATE VIEW materializes the stored definition, and SHOW CREATE TABLE on
// a view delegates to the same builder, so both must capture the view itself.
func TestShowCreateViewTracksTargetDependency(t *testing.T) {
	for _, sql := range []string{
		"show create view v1",
		"show create table v1",
	} {
		t.Run(sql, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			def := mock.ctxt.tables["v1"]
			require.NotNil(t, def)
			def.DbId, def.TblId, def.Version = 52, 200, 9
			def.TableType = catalog.SystemViewRel
			def.ViewSql.View = `{"Stmt":"create view v1 as select n_name from nation","DefaultDatabase":"tpch"}`

			p, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			target := showPrepareTargetDependency(t, p, "v1")
			require.Equal(t, int64(52), target.GetDb())
			require.Equal(t, int64(200), target.GetObj())
			require.Equal(t, int64(9), target.GetServer())
			require.Nil(t, target.GetSnapshot())
			requireTargetDependencyCollected(t, mock, target, p)
		})
	}
}

// TestShowIndexTracksTargetDependency covers #33367: SHOW INDEX reads catalog
// rows rather than the target, so a dropped table otherwise keeps serving
// warmed handles as an empty success. The builder must capture the resolved
// object for EXECUTE-time invalidation, including the WHERE variant.
func TestShowIndexTracksTargetDependency(t *testing.T) {
	for _, tc := range []struct {
		sql   string
		table string
	}{
		{sql: "show index from single_idx_t", table: "single_idx_t"},
		{sql: "show index from tpch.nation", table: "nation"},
		{sql: "show index from single_idx_t where Key_name = 'PRIMARY'", table: "single_idx_t"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			def := mock.ctxt.tables[tc.table]
			require.NotNil(t, def)
			def.DbId, def.TblId, def.Version = 62, 300, 13

			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			target := showPrepareTargetDependency(t, p, tc.table)
			require.Equal(t, int64(62), target.GetDb())
			require.Equal(t, int64(300), target.GetObj())
			require.Equal(t, int64(13), target.GetServer())
			require.Nil(t, target.GetSnapshot())
			requireTargetDependencyCollected(t, mock, target, p)
		})
	}
}

// TestShowMetadataDependenciesCarryResolvedSnapshot pins the qualifier
// contract of the captured dependency: a snapshot-qualified SHOW create keeps
// the immutable historical identity (named snapshot recorded for the
// missing-snapshot lifecycle check), while an ordinary target ref revalidates
// the live table.
func TestShowMetadataDependenciesCarryResolvedSnapshot(t *testing.T) {
	snap := &plan.Snapshot{
		TS:        &timestamp.Timestamp{PhysicalTime: 1748352000},
		ExtraInfo: &plan.SnapshotExtraInfo{Name: "sp_test_33353", Level: "database"},
	}
	require.True(t, IsSnapshotValid(snap))

	historical := &Query{}
	setShowMetadataDependencies(historical, &plan.ObjectRef{SchemaName: "db1", ObjName: "t1"},
		&plan.TableDef{DbId: 7, TblId: 9, Version: 11, DbName: "db1", Name: "t1"}, nil, false, snap)
	require.Len(t, historical.CatalogDependencies, 1)
	captured := historical.CatalogDependencies[0]
	require.NotNil(t, captured.GetSnapshot(), "snapshot-qualified SHOW CREATE must record the resolved named snapshot")
	require.Equal(t, "sp_test_33353", captured.GetSnapshot().GetExtraInfo().GetName(),
		"the named snapshot identity must survive capture for the missing-snapshot lifecycle check")
	require.Equal(t, "database", captured.GetSnapshot().GetExtraInfo().GetLevel())
	require.True(t, IsSnapshotValid(captured.GetSnapshot()))

	live := &Query{}
	setShowMetadataDependencies(live, &plan.ObjectRef{SchemaName: "db1", ObjName: "t1"},
		&plan.TableDef{DbId: 7, TblId: 9, Version: 11, DbName: "db1", Name: "t1"}, nil, false, nil)
	require.Len(t, live.CatalogDependencies, 1)
	require.Nil(t, live.CatalogDependencies[0].GetSnapshot(),
		"an ordinary target must revalidate the live table, not freeze history")
}

func TestDatabaseDefaultDependencyMarkerIsDisjointFromPhysicalRefs(t *testing.T) {
	// A permitted user relation spelled mo_database_defaults and the synthetic
	// database-default dependency must never collapse into one identity:
	// dispatch keys on the disjoint marker and dedup keeps identities, not
	// spellings (review 6099442104 collision follow-up).
	physical := &plan.ObjectRef{
		Db: 7, Obj: 27, SchemaName: "d1", ObjName: "mo_database_defaults", Server: 3,
	}
	synthetic := &plan.ObjectRef{
		Db: 7, Obj: DatabaseDefaultDependencyObjID, SchemaName: "d1",
		ObjName: "mo_database_defaults", Server: 1,
	}
	require.False(t, IsDatabaseDefaultDependency(physical))
	require.True(t, IsDatabaseDefaultDependency(synthetic))
	forward := appendPrepareSchemas(nil, physical, synthetic)
	require.Len(t, forward, 2,
		"the physical relation and the synthetic default dependency both survive capture")
	require.Same(t, physical, forward[0])
	require.Same(t, synthetic, forward[1])
	backward := appendPrepareSchemas(nil, synthetic, physical)
	require.Len(t, backward, 2,
		"capture order must not change which identities are retained")
	// Two identical physical refs still deduplicate for one relation, and two
	// synthetic markers for the same database stay one dependency.
	physicalAgain := &plan.ObjectRef{
		Db: 7, Obj: 27, SchemaName: "d1", ObjName: "mo_database_defaults", Server: 3,
	}
	dedupedPhysical := appendPrepareSchemas([]*plan.ObjectRef{physical}, physicalAgain)
	require.Len(t, dedupedPhysical, 1)
	syntheticAgain := &plan.ObjectRef{
		Db: 7, Obj: DatabaseDefaultDependencyObjID, SchemaName: "d1",
		ObjName: "mo_database_defaults", Server: 1,
	}
	dedupedSynthetic := appendPrepareSchemas([]*plan.ObjectRef{synthetic}, syntheticAgain)
	require.Len(t, dedupedSynthetic, 1)
}
