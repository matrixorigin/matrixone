// Copyright 2021 Matrix Origin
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

package compile

import (
	"errors"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestRemapQueryPublicationCopyUsesColumnMapping(t *testing.T) {
	tp := plan.Type{Id: int32(types.T_int32), Width: 32, Scale: -1}
	originalColumn := &plan.ColDef{Name: "used", ColId: 10, Seqnum: 1, Typ: tp}
	newColumn := &plan.ColDef{Name: "used", ColId: 20, Seqnum: 0, Typ: tp}
	old := &plan.TableDef{TblId: 2, LogicalId: 1, Cols: []*plan.ColDef{originalColumn}}
	newTable := &plan.TableDef{TblId: 3, LogicalId: 1, Cols: []*plan.ColDef{newColumn}}
	definition := func() *pubsub.QueryPublicationDefinition {
		return &pubsub.QueryPublicationDefinition{Sources: []pubsub.QueryPublicationSource{{
			Name: "source", LogicalID: 1, PhysicalID: 2, Columns: []pubsub.QueryPublicationColumn{{Name: "used", Type: tp, Sequence: 1}},
		}}}
	}

	preserved := definition()
	require.True(t, remapQueryPublicationSource(preserved, "source", old, newTable, map[uint64]*plan.ColDef{10: newColumn}, false))
	require.Equal(t, uint32(0), preserved.Sources[0].Columns[0].Sequence)
	require.Equal(t, uint64(3), preserved.Sources[0].PhysicalID)

	replaced := definition()
	samePosition := *newColumn
	samePosition.Seqnum = 1
	newTable.Cols[0] = &samePosition
	require.True(t, remapQueryPublicationSource(replaced, "source", old, newTable, nil, false))
	require.Equal(t, pubsub.InvalidQueryPublicationColumn, replaced.Sources[0].Columns[0].Sequence)

	later := &plan.TableDef{TblId: 4, LogicalId: 1, Cols: []*plan.ColDef{originalColumn}}
	require.True(t, remapQueryPublicationSource(replaced, "source", newTable, later, map[uint64]*plan.ColDef{20: originalColumn}, false))
	require.Equal(t, pubsub.InvalidQueryPublicationColumn, replaced.Sources[0].Columns[0].Sequence)

	inPlace := definition()
	changed := *originalColumn
	changed.Typ.NotNullable = true
	require.True(t, remapQueryPublicationSource(inPlace, "source", old, &plan.TableDef{TblId: 2, LogicalId: 1, Cols: []*plan.ColDef{&changed}}, nil, false))
	require.Equal(t, pubsub.InvalidQueryPublicationColumn, inPlace.Sources[0].Columns[0].Sequence)

	constant := definition()
	constant.Sources[0].Columns = nil
	require.True(t, remapQueryPublicationSource(constant, "source", old, nil, nil, true))
	require.Equal(t, pubsub.InvalidQueryPublicationTable, constant.Sources[0].LogicalID)
}

func TestQueryPublicationDependencyUpdateSkipsSystemUpgradeTables(t *testing.T) {
	def := &plan.TableDef{TblId: 40000, DbId: 30000, TableType: catalog.SystemOrdinaryRel}
	for _, table := range []struct{ db, name string }{
		{"system", "statement_info"},
		{"system_metrics", "metric"},
		{"mo_task", "sys_async_task"},
		{"mo_catalog", "mo_pubs"},
		{"information_schema", "table_constraints"},
		{"mysql", "user"},
	} {
		t.Run(table.db, func(t *testing.T) {
			// No process or catalog exists. A lookup here would require the
			// new columns before these historical upgrades install them.
			var c Compile
			require.NoError(t, c.prepareQueryPublicationDependencyUpdate(table.db, table.name, def))
			require.NoError(t, c.updateQueryPublicationDependencies(table.db, table.name, def, nil, nil, true))
		})
	}
}

func TestDropDatabaseChecksCurrentQueryPublicationIdentity(t *testing.T) {
	const probe = "select 1 from mo_catalog.mo_pubs where account_id=4 and database_id=18 and scope_kind=1 limit 1"
	t.Run("registration became visible", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := &alterCopyInsertSpyExecutor{results: map[string]executor.Result{}}
		c := newAlterCopyPrecheckCompile(t, ctrl, backend)
		backend.results[probe] = newAlterCopyFixedResult(t, c.proc.Mp(), types.T_int64.ToType(), []int64{1})
		require.ErrorContains(t, c.checkQueryPublicationBeforeDropDatabase(4, 18, "source"),
			"can not drop database 'source' which is publishing")
		require.Equal(t, []string{probe}, backend.executedSQLs)
	})
	t.Run("empty set or probe error", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		backend := &alterCopyInsertSpyExecutor{errs: map[string]error{}}
		c := newAlterCopyPrecheckCompile(t, ctrl, backend)
		require.NoError(t, c.checkQueryPublicationBeforeDropDatabase(4, 18, "source"))
		failure := errors.New("catalog read failed")
		backend.errs[probe] = failure
		require.ErrorIs(t, c.checkQueryPublicationBeforeDropDatabase(4, 18, "source"), failure)
	})
}
