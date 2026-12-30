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

package frontend

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

// Only the metadata accessor is needed by the eligibility predicate. No
// relation IO is valid in these tests; the gate must be pure metadata logic.
type multisetGateRelation struct {
	engine.Relation
	def *plan.TableDef
}

func (r *multisetGateRelation) GetTableDef(context.Context) *plan.TableDef { return r.def }

func multisetGateTableDef(oid types.T) *plan.TableDef {
	return &plan.TableDef{Cols: []*plan.ColDef{{Name: "v", Typ: plan.Type{Id: int32(oid)}}}}
}

func TestDataBranchVisibleMultisetEligibility(t *testing.T) {
	makeTables := func() tableStuff {
		var tables tableStuff
		tables.tarRel = &multisetGateRelation{def: multisetGateTableDef(types.T_int64)}
		tables.baseRel = &multisetGateRelation{def: multisetGateTableDef(types.T_int64)}
		tables.lcaRel = &multisetGateRelation{def: multisetGateTableDef(types.T_int64)}
		tables.def.pkKind = fakeKind
		tables.def.colNames = []string{"v"}
		tables.def.baseColNames = []string{"v"}
		tables.def.lcaColNames = []string{"v"}
		tables.def.visibleIdxes = []int{0}
		tables.def.commonVisibleIdxes = []int{0}
		tables.def.baseColToTarIdx = []int{0}
		return tables
	}
	for _, tc := range []struct {
		name string
		edit func(*tableStuff, *branchMetaInfo, *compositeOption, *types.TS, *types.TS)
		want bool
	}{
		{"same baseline and schema", nil, true},
		{"accept merge", func(_ *tableStuff, _ *branchMetaInfo, o *compositeOption, _, _ *types.TS) {
			o.merge = true
			o.conflictOpt = &tree.ConflictOpt{Opt: tree.CONFLICT_ACCEPT}
		}, true},
		{"real pk", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) { x.def.pkKind = normalKind }, false},
		{"no LCA", func(_ *tableStuff, d *branchMetaInfo, _ *compositeOption, _, _ *types.TS) { d.lcaTableId = 0 }, false},
		{"different LCA probes", func(_ *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, b *types.TS) { *b = types.BuildTS(2, 0) }, false},
		{"empty LCA probes", func(_ *tableStuff, _ *branchMetaInfo, _ *compositeOption, a, b *types.TS) {
			*a = types.TS{}
			*b = types.TS{}
		}, false},
		{"merge default conflict", func(_ *tableStuff, _ *branchMetaInfo, o *compositeOption, _, _ *types.TS) { o.merge = true }, false},
		{"merge skip conflict", func(_ *tableStuff, _ *branchMetaInfo, o *compositeOption, _, _ *types.TS) {
			o.merge = true
			o.conflictOpt = &tree.ConflictOpt{Opt: tree.CONFLICT_SKIP}
		}, false},
		{"pick retains conflicts", func(_ *tableStuff, _ *branchMetaInfo, o *compositeOption, _, _ *types.TS) {
			o.preservePickConflicts = true
		}, false},
		{"zero LCA history", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.lcaHasZeroHistory = true
		}, false},
		{"restore collection", func(_ *tableStuff, d *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			d.restoredPick = &restoredPickCollection{}
		}, false},
		{"source path starts at fork", func(_ *tableStuff, d *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			d.tarPathStartsAtFork = true
		}, false},
		{"bounded source relation", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.pickSourceBefore.relation = &multisetGateRelation{}
		}, false},
		{"different physical LCA table", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) { x.lcaProbeTableId = 9 }, false},
		{"nil LCA relation", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) { x.lcaRel = nil }, false},
		{"empty visible layout", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) { x.def.visibleIdxes = nil }, false},
		{"different visible layout", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.def.commonVisibleIdxes = nil
		}, false},
		{"mapping count mismatch", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.def.baseColToTarIdx = nil
		}, false},
		{"target-only visible column", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.def.tarOnlyIdxes = []int{0}
		}, false},
		{"negative column mapping", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.def.baseColToTarIdx = []int{-1}
		}, false},
		{"schema rebuild lineage edge", func(_ *tableStuff, d *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			d.pathFromLCAToBaseLineageOnly = []bool{false, true}
		}, false},
		{"source rebuild lineage edge", func(_ *tableStuff, d *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			d.pathFromLCAToTarLineageOnly = []bool{true}
		}, false},
		{"missing definition", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.baseRel = &multisetGateRelation{}
		}, false},
		{"mismatched column name", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.def.baseColNames = []string{"other"}
		}, false},
		{"missing LCA column", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.lcaRel = &multisetGateRelation{def: &plan.TableDef{}}
		}, false},
		{"incompatible SQL type", func(x *tableStuff, _ *branchMetaInfo, _ *compositeOption, _, _ *types.TS) {
			x.baseRel = &multisetGateRelation{def: multisetGateTableDef(types.T_varchar)}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tables := makeTables()
			dag := branchMetaInfo{lcaTableId: 1}
			opt := compositeOption{}
			a, b := types.BuildTS(1, 0), types.BuildTS(1, 0)
			if tc.edit != nil {
				tc.edit(&tables, &dag, &opt, &a, &b)
			}
			require.Equal(t, tc.want, canCompareFakePKDeltas(t.Context(), tables, dag, opt, a, b))
		})
	}
}
