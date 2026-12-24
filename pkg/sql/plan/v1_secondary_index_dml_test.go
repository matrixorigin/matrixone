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
	base := registerMockV1IndexDDL(t, mock, 99101, `
		create table v1_regular (
			id int primary key,
			v varchar(32) not null,
			a varchar(20),
			n int,
			unique key uq_v (v),
			key k_a (a),
			key k_an (a, n)
		) default character set utf8mb4 collate utf8mb4_unicode_ci`)
	require.Equal(t, collation.KeyFormatV1, base.KeyFormat)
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

func registerMockV1IndexDDL(t *testing.T, mock *MockOptimizer, tableID uint64, ddl string) *planpb.TableDef {
	t.Helper()
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, ddl, 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(&mock.ctxt, stmt, false, nil)
	require.NoError(t, err)
	createTable := p.GetDdl().GetCreateTable()
	base := createTable.GetTableDef()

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
			col.ColId = uint64(i)
			def.Name2ColIndex[col.Name] = int32(i)
		}
		mock.ctxt.tables[def.Name] = def
		mock.ctxt.id2name[tblID] = def.Name
		mock.ctxt.objects[def.Name] = &planpb.ObjectRef{SchemaName: "tpch", ObjName: def.Name, Obj: int64(tblID)}
	}
	appendRowID(base, tableID)
	for i, indexTable := range createTable.GetIndexTables() {
		appendRowID(indexTable, tableID+uint64(i)+1)
	}
	require.NoError(t, planpb.RequireLegacyCollations(base))

	return base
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

func TestV1RegularSecondaryIndexBinaryPrefixDML(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"insert", "insert into v1_binary values (1, 'Alpha', 1, 'ABCD')"},
		{"update", "update v1_binary set b='CDEF' where id=1"},
		{"delete", "delete from v1_binary where id=1"},
		{"odku", "insert into v1_binary values (1, 'Alpha', 1, 'ABCD') on duplicate key update b=values(b)"},
		{"replace", "replace into v1_binary values (1, 'Alpha', 1, 'ABCD')"},
		{"fk delete set null", "delete from v1_parent where id=1"},
		{"fk replace set null", "replace into v1_parent values (1)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			parent := registerMockV1IndexDDL(t, mock, 99100, "create table v1_parent (id int primary key)")
			child := registerMockV1IndexDDL(t, mock, 99110, `
				create table v1_binary (
					id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique,
					pid int, b binary(4), key k_b(b(2)), key k_pid_b(pid,b(2))
				)`)
			// The mock catalog publishes the same FK metadata that a real
			// CREATE TABLE would persist; DDL FK validation is exercised in SQL integration.
			child.Fkeys = []*planpb.ForeignKeyDef{{
				Name: "fk_binary_parent", ForeignTbl: parent.TblId,
				Cols:        []uint64{child.Cols[child.Name2ColIndex["pid"]].ColId},
				ForeignCols: []uint64{parent.Cols[parent.Name2ColIndex["id"]].ColId},
				OnDelete:    planpb.ForeignKeyDef_SET_NULL,
			}}
			parent.RefChildTbls = []uint64{child.TblId}
			require.Equal(t, collation.KeyFormatV1, child.KeyFormat)
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)

			// All V1 secondary serializers containing the BINARY prefix must
			// consume the two-byte VARBINARY slice of the declared BINARY(4).
			// A cast back to BINARY(4) here would reintroduce zero padding.
			count := 0
			var walk func(*planpb.Expr)
			walk = func(expr *planpb.Expr) {
				if expr == nil || expr.GetF() == nil {
					return
				}
				fn := expr.GetF()
				if fn.Func.ObjName == "physical_serial_full" {
					for _, arg := range fn.Args {
						if !exprHasBinaryPrefix(arg) {
							continue
						}
						count++
						require.Equal(t, int32(types.T_varbinary), arg.Typ.Id, "%s", tc.sql)
						require.Equal(t, int32(2), arg.Typ.Width, "%s", tc.sql)
					}
				}
				for _, arg := range fn.Args {
					walk(arg)
				}
			}
			for _, node := range p.GetQuery().Nodes {
				for _, exprs := range [][]*planpb.Expr{node.ProjectList, node.OnList, node.FilterList} {
					for _, expr := range exprs {
						walk(expr)
					}
				}
				if node.NodeType == planpb.Node_PRE_INSERT_SK && len(node.ProjectList) == 3 {
					input := p.GetQuery().Nodes[node.Children[0]].ProjectList
					require.Equal(t, int32(types.T_Rowid), input[len(input)-1].Typ.Id)
					require.Equal(t, int32(types.T_Rowid), node.ProjectList[2].Typ.Id)
				}
			}
			require.Positive(t, count, "no physical BINARY prefix key in plan for %s", tc.sql)
		})
	}
}

// Preserve the existing V1 UNIQUE key construction for each DML path.
// INSERT and ODKU use a prefix cast back to the declared BINARY width.
// UPDATE, DELETE and REPLACE use the shortened VARBINARY expression.
func TestV1SecondaryIndexUniqueBinaryPrefixDML(t *testing.T) {
	for _, tc := range []struct {
		name   string
		sql    string
		padded bool
	}{
		{"insert", "insert into v1_unique_binary (id,u,b,n) values (1, 'Alpha', 'ABCD', 1)", true},
		{"update", "update v1_unique_binary set b='CDEF' where id=1", false},
		{"delete", "delete from v1_unique_binary where id=1", false},
		{"odku", "insert into v1_unique_binary (id,u,b,n) values (1, 'Alpha', 'ABCD', 1) on duplicate key update payload=1", true},
		{"replace", "replace into v1_unique_binary (id,u,b,n) values (1, 'Alpha', 'ABCD', 1)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			base := registerMockV1IndexDDL(t, mock, 99110, `
				create table v1_unique_binary (
					id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique,
					b binary(4), n int, payload int default 0, unique key uq_bn(b(2),n)
				)`)
			require.Equal(t, collation.KeyFormatV1, base.KeyFormat)
			var idx *planpb.IndexDef
			for _, index := range base.Indexes {
				if index.IndexName == "uq_bn" {
					idx = index
				}
			}
			require.NotNil(t, idx)
			require.Equal(t, collation.KeyFormatV1, idx.KeyFormat)
			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)
			query := p.GetQuery()
			require.NotNil(t, findUpdateCtxByTableName(query, idx.IndexTableName))
			count := 0
			var walk func(*planpb.Expr)
			walk = func(expr *planpb.Expr) {
				if expr == nil || expr.GetF() == nil {
					return
				}
				fn := expr.GetF()
				if fn.Func.ObjName == "physical_serial" {
					for _, arg := range fn.Args {
						if exprHasBinaryPrefix(arg) {
							if tc.padded {
								requirePaddedBinaryPrefix(t, arg)
							} else {
								require.Equal(t, int32(types.T_varbinary), arg.Typ.Id, "%s", tc.sql)
								require.Equal(t, int32(2), arg.Typ.Width, "%s", tc.sql)
							}
							count++
						}
					}
				}
				for _, arg := range fn.Args {
					walk(arg)
				}
			}
			for _, node := range query.Nodes {
				for _, exprs := range [][]*planpb.Expr{node.ProjectList, node.OnList, node.FilterList} {
					for _, expr := range exprs {
						walk(expr)
					}
				}
			}
			require.Positive(t, count, "no physical UNIQUE BINARY prefix key for %s", tc.sql)
		})
	}
}

func TestV1SecondaryIndexSingleUniqueBinaryPrefixODKU(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	base := registerMockV1IndexDDL(t, mock, 99110, `
		create table v1_unique_binary (
			id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique,
			b binary(4), payload int default 0, unique key uq_b(b(2))
		)`)
	require.Equal(t, collation.KeyFormatV1, base.KeyFormat)
	p, err := runOneStmt(mock, t, "insert into v1_unique_binary (id,u,b) values (2, 'Beta', 'ABEF') on duplicate key update payload=1")
	require.NoError(t, err)

	// Target arbitration constructs its own hidden-index join, independently
	// of the writer's projection. Both need the declared BINARY(4) key.
	var projections, probes int
	var walk func(*planpb.Expr, *int)
	walk = func(expr *planpb.Expr, count *int) {
		if expr == nil || expr.GetF() == nil {
			return
		}
		fn := expr.GetF()
		if fn.Func.ObjName == "cast" && len(fn.Args) > 0 &&
			fn.Args[0].GetF() != nil && fn.Args[0].GetF().Func.ObjName == "substring" &&
			exprHasBinaryPrefix(expr) {
			requirePaddedBinaryPrefix(t, expr)
			(*count)++
		}
		for _, arg := range fn.Args {
			walk(arg, count)
		}
	}
	for _, node := range p.GetQuery().Nodes {
		for _, expr := range node.ProjectList {
			walk(expr, &projections)
		}
		for _, expr := range node.OnList {
			walk(expr, &probes)
		}
	}
	require.Positive(t, projections, "missing padded writer key")
	require.Positive(t, probes, "missing padded ODKU target probe")
}

func TestV1SecondaryIndexUniqueBinaryPrefixLockAndPreInsert(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	base := registerMockV1IndexDDL(t, mock, 99110, `
		create table v1_unique_binary (
			id int primary key, u varchar(20) collate utf8mb4_unicode_ci unique,
			b binary(4), n int, unique key uq_bn(b(2),n)
		)`)
	builder := NewQueryBuilder(planpb.Query_SELECT, &mock.ctxt, false, true)
	bindCtx := NewBindContext(builder, nil)
	input := &planpb.Node{NodeType: planpb.Node_PROJECT}
	positions := make(map[string]int32)
	for i, col := range base.Cols {
		positions[base.Name+"."+col.Name] = int32(i)
		input.ProjectList = append(input.ProjectList, &planpb.Expr{
			Typ: col.Typ, Expr: &planpb.Expr_Col{Col: &planpb.ColRef{ColPos: int32(i), Name: col.Name}},
		})
	}
	var idxPos int
	var idx *planpb.IndexDef
	for i, index := range base.Indexes {
		if index.IndexName == "uq_bn" {
			idxPos, idx = i, index
		}
	}
	require.NotNil(t, idx)
	require.Equal(t, collation.KeyFormatV1, idx.KeyFormat)

	// Independently exercise the lock projection, which runs before dedup.
	lockInput := &planpb.Node{ProjectList: append([]*planpb.Expr(nil), input.ProjectList...)}
	require.NoError(t, builder.materializeInsertUniqueLockKeys(base, make([]bool, len(base.Indexes)), positions, lockInput))
	lockPos, ok := positions[idx.IndexTableName+"."+catalog.IndexTableIndexColName]
	require.True(t, ok)
	lockKey := lockInput.ProjectList[lockPos].GetF()
	require.NotNil(t, lockKey)
	require.Equal(t, "physical_serial", lockKey.Func.ObjName)
	requirePaddedBinaryPrefix(t, lockKey.Args[0])

	// PRE_INSERT_UK on the existing INSERT path first projects a shortened
	// prefix, then casts the reference back to the declared BINARY width.
	// Preserve that two-stage projection for existing V1 UNIQUE indexes.
	sourceID := builder.appendNode(input, bindCtx)
	_, err := appendPreInsertPlan(builder, bindCtx, base, sourceID, idxPos, false, false, mock.ctxt.tables[idx.IndexTableName], true)
	require.NoError(t, err)
	for _, node := range builder.qry.Nodes {
		if node.NodeType != planpb.Node_PRE_INSERT_UK {
			continue
		}
		project := builder.qry.Nodes[node.Children[0]]
		require.Len(t, node.PreInsertUkCtx.Columns, 1)
		key := project.ProjectList[node.PreInsertUkCtx.Columns[0]].GetF()
		require.NotNil(t, key)
		require.Equal(t, "physical_serial", key.Func.ObjName)
		arg := key.Args[0]
		require.Equal(t, int32(types.T_binary), arg.Typ.Id)
		require.Equal(t, int32(4), arg.Typ.Width)
		cast := arg.GetF()
		require.NotNil(t, cast)
		require.Equal(t, "cast", cast.Func.ObjName)
		require.NotNil(t, cast.Args[0].GetCol())
		prefix := builder.qry.Nodes[project.Children[0]].ProjectList[cast.Args[0].GetCol().ColPos]
		require.True(t, exprHasBinaryPrefix(prefix))
		require.Equal(t, int32(types.T_varbinary), prefix.Typ.Id)
		require.Equal(t, int32(2), prefix.Typ.Width)
		return
	}
	t.Fatal("missing PRE_INSERT_UK")
}

func requirePaddedBinaryPrefix(t *testing.T, expr *planpb.Expr) {
	t.Helper()
	require.Equal(t, int32(types.T_binary), expr.Typ.Id)
	require.Equal(t, int32(4), expr.Typ.Width)
	fn := expr.GetF()
	require.NotNil(t, fn)
	require.Equal(t, "cast", fn.Func.ObjName)
	require.Len(t, fn.Args, 2)
	require.True(t, exprHasBinaryPrefix(fn.Args[0]))
	require.Equal(t, int32(types.T_varbinary), fn.Args[0].Typ.Id)
	require.Equal(t, int32(2), fn.Args[0].Typ.Width)
}

func exprHasBinaryPrefix(expr *planpb.Expr) bool {
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	if fn.Func.ObjName == "substring" && len(fn.Args) == 3 &&
		fn.Args[0].Typ.Id == int32(types.T_binary) && fn.Args[0].Typ.Width == 4 &&
		fn.Args[1].GetLit().GetI64Val() == 1 && fn.Args[2].GetLit().GetI64Val() == 2 {
		return true
	}
	for _, arg := range fn.Args {
		if exprHasBinaryPrefix(arg) {
			return true
		}
	}
	return false
}

func exprHasSubstring(expr *planpb.Expr) bool {
	if expr == nil {
		return false
	}
	fn := expr.GetF()
	if fn == nil {
		return false
	}
	if fn.Func.GetObjName() == "substring" {
		return true
	}
	for _, arg := range fn.Args {
		if exprHasSubstring(arg) {
			return true
		}
	}
	return false
}

func TestV1PrefixedPKSecondaryIndexDMLPreservesFullPKSuffix(t *testing.T) {
	for _, tc := range []struct {
		name           string
		ddl            string
		sql            string
		prefixSlot     int
		fullPKSlot     int
		wantArgCount   int
		wantFullPKType types.T
		wantFullWidth  int32
		withFK         bool
	}{
		{
			name:           "binary_leading_insert",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2), n))",
			sql:            "insert into v1_pk_pref values ('ABCD', 'Alpha', 1), ('ABEF', 'Beta', 1)",
			prefixSlot:     0,
			fullPKSlot:     2,
			wantArgCount:   3,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
		},
		{
			name:           "binary_leading_update_non_pk",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2), n))",
			sql:            "update v1_pk_pref set n = 2 where id = 'ABCD'",
			prefixSlot:     0,
			fullPKSlot:     2,
			wantArgCount:   3,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
		},
		{
			name:           "binary_leading_update_pk",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2), n))",
			sql:            "update v1_pk_pref set id = 'ABGH' where id = 'ABCD'",
			prefixSlot:     0,
			fullPKSlot:     2,
			wantArgCount:   3,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
		},
		{
			name:           "binary_leading_delete",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2), n))",
			sql:            "delete from v1_pk_pref where id = 'ABCD'",
			prefixSlot:     0,
			fullPKSlot:     2,
			wantArgCount:   3,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
		},
		{
			name:           "binary_leading_replace",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2), n))",
			sql:            "replace into v1_pk_pref values ('ABCD', 'Alpha', 3)",
			prefixSlot:     0,
			fullPKSlot:     2,
			wantArgCount:   3,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
		},
		{
			name:           "binary_leading_odku",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2), n))",
			sql:            "insert into v1_pk_pref values ('ABCD', 'Alpha', 9) on duplicate key update n = values(n)",
			prefixSlot:     0,
			fullPKSlot:     2,
			wantArgCount:   3,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
		},
		{
			name:           "binary_single_part_insert",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2)))",
			sql:            "insert into v1_pk_pref values ('ABCD', 'Alpha', 1)",
			prefixSlot:     0,
			fullPKSlot:     1,
			wantArgCount:   2,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
		},
		{
			name:           "binary_single_part_delete",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2)))",
			sql:            "delete from v1_pk_pref where id = 'ABCD'",
			prefixSlot:     0,
			fullPKSlot:     1,
			wantArgCount:   2,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
		},
		{
			name:           "binary_trailing_pk_prefix_replace",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (n, id(2)))",
			sql:            "replace into v1_pk_pref values ('ABCD', 'Alpha', 1)",
			prefixSlot:     1,
			fullPKSlot:     2,
			wantArgCount:   3,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
		},
		{
			name:           "varchar_leading_update",
			ddl:            "create table v1_pk_pref (id varchar(20) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, n int, key k (id(2), n))",
			sql:            "update v1_pk_pref set n = 2 where id = 'ABCD'",
			prefixSlot:     0,
			fullPKSlot:     2,
			wantArgCount:   3,
			wantFullPKType: types.T_varchar,
			wantFullWidth:  20,
		},
		{
			name:           "fk_delete_set_null_with_prefixed_pk",
			ddl:            "create table v1_pk_pref (id binary(4) primary key, u varchar(20) collate utf8mb4_unicode_ci unique, pid int, key k (id(2), pid))",
			sql:            "delete from v1_parent_pk where id = 1",
			prefixSlot:     0,
			fullPKSlot:     2,
			wantArgCount:   3,
			wantFullPKType: types.T_binary,
			wantFullWidth:  4,
			withFK:         true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true, newPlanTestProcess(t))
			var parent *planpb.TableDef
			if tc.withFK {
				parent = registerMockV1IndexDDL(t, mock, 99200, "create table v1_parent_pk (id int primary key)")
			}
			child := registerMockV1IndexDDL(t, mock, 99210, tc.ddl)
			if tc.withFK {
				child.Fkeys = []*planpb.ForeignKeyDef{{
					Name:        "fk_pk_pref_parent",
					ForeignTbl:  parent.TblId,
					Cols:        []uint64{child.Cols[child.Name2ColIndex["pid"]].ColId},
					ForeignCols: []uint64{parent.Cols[parent.Name2ColIndex["id"]].ColId},
					OnDelete:    planpb.ForeignKeyDef_SET_NULL,
				}}
				parent.RefChildTbls = []uint64{child.TblId}
			}

			p, err := runOneStmt(mock, t, tc.sql)
			require.NoError(t, err)

			count := 0
			var walk func(*planpb.Expr)
			walk = func(expr *planpb.Expr) {
				if expr == nil || expr.GetF() == nil {
					return
				}
				fn := expr.GetF()
				if fn.Func.GetObjName() == "physical_serial_full" {
					count++
					require.Len(t, fn.Args, tc.wantArgCount, "%s", tc.sql)
					prefixArg := fn.Args[tc.prefixSlot]
					require.True(t, exprHasSubstring(prefixArg), "expected substring on prefix slot %d in %s", tc.prefixSlot, tc.sql)
					if tc.wantFullPKType == types.T_binary {
						require.Equal(t, int32(types.T_varbinary), prefixArg.Typ.Id, "%s", tc.sql)
						require.Equal(t, int32(2), prefixArg.Typ.Width, "%s", tc.sql)
					}
					fullPKArg := fn.Args[tc.fullPKSlot]
					require.False(t, exprHasSubstring(fullPKArg), "full PK alias suffix slot %d must not be truncated in %s", tc.fullPKSlot, tc.sql)
					require.Equal(t, int32(tc.wantFullPKType), fullPKArg.Typ.Id, "%s", tc.sql)
					require.Equal(t, tc.wantFullWidth, fullPKArg.Typ.Width, "%s", tc.sql)
				}
				for _, arg := range fn.Args {
					walk(arg)
				}
			}
			for _, node := range p.GetQuery().Nodes {
				for _, exprs := range [][]*planpb.Expr{node.ProjectList, node.OnList, node.FilterList} {
					for _, expr := range exprs {
						walk(expr)
					}
				}
				if node.NodeType == planpb.Node_PRE_INSERT_SK && len(node.ProjectList) == 3 {
					input := p.GetQuery().Nodes[node.Children[0]].ProjectList
					require.Equal(t, int32(types.T_Rowid), input[len(input)-1].Typ.Id)
					require.Equal(t, int32(types.T_Rowid), node.ProjectList[2].Typ.Id)
				}
			}
			require.Positive(t, count, "expected at least one physical_serial_full expression for %s", tc.sql)
		})
	}
}
