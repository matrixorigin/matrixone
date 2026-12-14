// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// registerMockV1RegularSecondaryIndexTable builds a native Unicode table with
// a V1 unique index plus one- and two-column regular secondary indexes
// through the planner, then publishes the base and hidden index relations in
// the mock catalog. It returns the hidden table names of k_a and k_an; both
// store a serialized key because regular indexes append the primary key.
func registerMockV1RegularSecondaryIndexTable(t *testing.T, mock *MockOptimizer) (string, string) {
	t.Helper()
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, `
		create table v1_regular (
			id int primary key,
			v varchar(32) not null,
			a varchar(20),
			n int,
			unique key uq_v (v),
			key k_a (a),
			key k_an (a, n)
		) default character set utf8mb4 collate utf8mb4_unicode_ci`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(&mock.ctxt, stmt, false, nil)
	require.NoError(t, err)
	createTable := p.GetDdl().GetCreateTable()
	base := createTable.GetTableDef()
	require.Equal(t, collation.KeyFormatV1, base.KeyFormat)

	appendRowID := func(def *planpb.TableDef, tblID uint64) {
		def.TblId = tblID
		def.DbName = "tpch"
		def.TableType = catalog.SystemOrdinaryRel
		if strings.HasPrefix(def.Name, catalog.IndexTableNamePrefix) {
			def.TableType = catalog.SystemIndexRel
		}
		def.Cols = append(def.Cols, &planpb.ColDef{
			Name:    catalog.Row_ID,
			Hidden:  true,
			Typ:     planpb.Type{Id: int32(types.T_Rowid)},
			Default: &planpb.Default{NullAbility: true},
		})
		def.Name2ColIndex = make(map[string]int32, len(def.Cols))
		for i, col := range def.Cols {
			def.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.tables[def.Name] = def
		mock.ctxt.objects[def.Name] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: def.Name, Obj: int64(tblID)}
	}
	appendRowID(base, 99101)
	for i, indexTable := range createTable.GetIndexTables() {
		appendRowID(indexTable, uint64(99102+i))
	}
	require.NoError(t, planpb.RequireLegacyCollations(base))

	var kA, kAN string
	for _, index := range base.Indexes {
		require.Equal(t, collation.KeyFormatV1, index.KeyFormat, index.IndexName)
		switch index.IndexName {
		case "k_a":
			kA = index.IndexTableName
		case "k_an":
			kAN = index.IndexTableName
		}
	}
	require.NotEmpty(t, kA)
	require.NotEmpty(t, kAN)
	return kA, kAN
}

func collectPlanFunctionNames(query *planpb.Query) map[string]int {
	names := make(map[string]int)
	var walk func(*planpb.Expr)
	walk = func(expr *planpb.Expr) {
		if expr == nil {
			return
		}
		if fn := expr.GetF(); fn != nil {
			names[fn.Func.GetObjName()]++
			for _, arg := range fn.Args {
				walk(arg)
			}
		}
	}
	for _, node := range query.Nodes {
		for _, list := range [][]*planpb.Expr{node.ProjectList, node.FilterList, node.OnList} {
			for _, expr := range list {
				walk(expr)
			}
		}
	}
	return names
}

func TestV1RegularSecondaryIndexDMLUsesPhysicalKeys(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
		// wantCollationKey reports whether the single-part V1 unique key on v
		// is rebuilt, which materializes physical_collation_key(v).
		wantCollationKey bool
		// wantSecondary reports whether k_a and k_an are maintained.
		wantSecondary bool
	}{
		{
			name: "insert on duplicate key update",
			sql: "insert into v1_regular (id, v, a, n) values (1, 'x', 'a', 1) " +
				"on duplicate key update a = values(a)",
			wantCollationKey: true,
			wantSecondary:    true,
		},
		{
			name:             "replace",
			sql:              "replace into v1_regular (id, v, a, n) values (1, 'x', 'a', 1)",
			wantCollationKey: true,
			wantSecondary:    true,
		},
		{
			name:          "update secondary column",
			sql:           "update v1_regular set a = concat(a, 'b') where id = 1",
			wantSecondary: true,
		},
		{
			name:             "update unique column",
			sql:              "update v1_regular set v = concat(v, 'b') where id = 1",
			wantCollationKey: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			kA, kAN := registerMockV1RegularSecondaryIndexTable(t, mock)

			logicPlan, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			query := logicPlan.GetQuery()
			require.NotNil(t, query)

			// Regular secondary keys are serialized with their primary-key
			// suffix and keep NULL components through physical_serial_full,
			// matching the hidden-table writer. The legacy serializer must
			// never appear for a V1 table.
			names := collectPlanFunctionNames(query)
			require.Zero(t, names["serial_full"], "%v", names)
			if tc.wantCollationKey {
				require.Positive(t, names["physical_collation_key"], "%v", names)
			}
			if !tc.wantSecondary {
				// Changing only v leaves the secondary keys untouched.
				require.Zero(t, names["physical_serial_full"], "%v", names)
				require.Nil(t, findUpdateCtxByTableName(query, kA))
				require.Nil(t, findUpdateCtxByTableName(query, kAN))
				return
			}
			require.Positive(t, names["physical_serial_full"], "%v", names)
			for _, indexTable := range []string{kA, kAN} {
				updateCtx := findUpdateCtxByTableName(query, indexTable)
				require.NotNil(t, updateCtx, indexTable)
				require.NotEmpty(t, updateCtx.InsertCols, indexTable)
				require.NotEmpty(t, updateCtx.DeleteCols, indexTable)
			}
		})
	}
}

func TestHasUnsupportedNativeUnicodeSecondaryIndex(t *testing.T) {
	btree := tree.INDEX_TYPE_BTREE
	for _, tc := range []struct {
		name  string
		infos []*tree.Index
		want  bool
	}{
		{name: "none", want: false},
		{name: "nil entry", infos: []*tree.Index{nil}, want: true},
		{name: "implicit btree", infos: []*tree.Index{{}}, want: false},
		{name: "explicit btree key type", infos: []*tree.Index{{KeyType: btree}}, want: false},
		{name: "explicit btree option", infos: []*tree.Index{{IndexOption: &tree.IndexOption{IType: btree}}}, want: false},
		{name: "hash key type", infos: []*tree.Index{{KeyType: tree.INDEX_TYPE_HASH}}, want: true},
		{name: "ivfflat option", infos: []*tree.Index{{}, {IndexOption: &tree.IndexOption{IType: tree.INDEX_TYPE_IVFFLAT}}}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, hasUnsupportedNativeUnicodeSecondaryIndex(tc.infos))
		})
	}
}
