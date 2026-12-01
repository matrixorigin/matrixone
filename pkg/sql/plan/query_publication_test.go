// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	lockpb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationSelectWhitelist(t *testing.T) {
	cases := []struct {
		sql string
		ok  bool
	}{
		{"select t.* from t", true},
		{"select o.id, c.name from orders o left join sales.customers c on o.customer_id=c.id where o.status='paid'", true},
		{"select o.id + 1 as id from orders o inner join customers c on o.customer_id=c.id and c.name is not null", true},
		{"select count(*) from t", false},
		{"select (select 1) from t", false},
		{"select x from t where false and rand()>0", false},
		{"select x from t where not (b'0')", false},
		{"select x from t where x'00'", false},
		{"select x from t where x > 0 and b'1'", false},
		{"select x from t where x > 0 or x'00'", false},
		{"select x from t where x > 0 xor x'00'", false},
		{"select x from t where !b'1'", false},
		{"select t.x from t join u on b'1'", false},
		{"select not b'0' as x from t", false},
		{"select x'01' as bytes from t where x > 0", true},
		{"select x from t union all select x from u", false},
		{"select x from t order by x", false},
		{"select x from t limit 1", false},
		{"select x from t for update", false},
		{"select x from t where x = ?", false},
		{"select x from t where x = @session", false},
		{"select * from t cross join u", false},
		{"select * from t join u using(id)", false},
		{"select t.x from t left join u on u.x = abs(t.x)", false},
		{"select x from t{snapshot='saved'}", false},
		{"with cte_source as (select 1 as x) select x from cte_source", false},
	}
	for _, tc := range cases {
		t.Run(tc.sql, func(t *testing.T) {
			sql := "create publication p database sales query (" + tc.sql + ") account r"
			stmts, err := mysql.ParseWithSQLMode(context.Background(), sql, 1, "")
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			defer stmts[0].Free()
			cp, ok := stmts[0].(*tree.CreatePublication)
			require.True(t, ok)
			require.NotNil(t, cp.Query)
			require.Equal(t, tc.ok, ValidateQueryPublicationSelect(cp.Query))
			if tc.ok {
				formatted := tree.StringWithOpts(cp, dialect.MYSQL, tree.WithViewDefinition())
				reparsed, err := mysql.ParseWithSQLMode(context.Background(), formatted, 1, "")
				require.NoError(t, err)
				require.Len(t, reparsed, 1)
				defer reparsed[0].Free()
				require.True(t, ValidateQueryPublicationSelect(reparsed[0].(*tree.CreatePublication).Query))
			}
		})
	}
	empty, err := mysql.ParseWithSQLMode(context.Background(),
		"create publication p database sales query (select t.x from t) account ()", 1, "")
	require.NoError(t, err)
	require.Len(t, empty, 1)
	defer empty[0].Free()
	require.Empty(t, empty[0].(*tree.CreatePublication).AccountsSet.SetAccounts)

	into, err := mysql.ParseWithSQLMode(t.Context(), "select x into @out from t", 1, "")
	require.NoError(t, err)
	require.Len(t, into, 1)
	defer into[0].Free()
	intoSelect := into[0].(*tree.Select)
	require.NotEmpty(t, intoSelect.IntoVars)
	require.False(t, ValidateQueryPublicationSelect(intoSelect))

	for _, sql := range []string{
		"create publication p database sales query (select x from t into @out) account r",
		"create publication p database * query (select x from t) account r",
		"create publication p database sales table t query (select x from t) account r",
	} {
		stmts, err := mysql.ParseWithSQLMode(context.Background(), sql, 1, "")
		for _, stmt := range stmts {
			stmt.Free()
		}
		require.Error(t, err)
	}
}

func TestQueryPublicationFrozenSQLAdmission(t *testing.T) {
	d := pubsub.QueryPublicationDefinition{}
	for _, sql := range []string{
		"select * from t",
		"select id from t; select id from t",
		"select id from t where false and rand() > 0",
		"select id from (select id from t) as d",
	} {
		d.SQL = sql
		_, err := ParseQueryPublicationSelect(context.Background(), &d)
		require.Error(t, err, sql)
	}
	d.SQL = "select t.id from t"
	s, err := ParseQueryPublicationSelect(context.Background(), &d)
	require.NoError(t, err)
	defer s.Free()
	require.True(t, ValidateQueryPublicationSelect(s))
}

func TestQueryPublicationContractUsesLogicalAndColumnIdentity(t *testing.T) {
	column := pubsub.QueryPublicationColumn{Name: "filter", Sequence: 5, Type: planpb.Type{Id: 3, Width: 21}}
	definition := func(logical, physical uint64, filter pubsub.QueryPublicationColumn) *pubsub.QueryPublicationDefinition {
		return &pubsub.QueryPublicationDefinition{
			Columns: []pubsub.QueryPublicationColumn{{Name: "out", Type: planpb.Type{Id: 3}}},
			Sources: []pubsub.QueryPublicationSource{{Name: "table", LogicalID: logical, PhysicalID: physical, Columns: []pubsub.QueryPublicationColumn{filter}}},
		}
	}
	expected := definition(10, 11, column)
	require.True(t, QueryPublicationContractMatches(expected, definition(10, 12, column), true))
	require.False(t, QueryPublicationContractMatches(expected, definition(20, 12, column), true))
	require.True(t, QueryPublicationContractMatches(expected, definition(20, 12, column), false))
	recreated := column
	recreated.Sequence++
	require.False(t, QueryPublicationContractMatches(expected, definition(10, 11, recreated), true))
	require.True(t, QueryPublicationContractMatches(expected, definition(20, 12, recreated), false))
	recreated.Type.Width++
	require.False(t, QueryPublicationContractMatches(expected, definition(10, 11, recreated), false))
}

func TestQueryPublicationConversionsAreStable(t *testing.T) {
	pType := func(id types.T, width int32) Type { return Type{Id: int32(id), Width: width} }
	set := Type{Id: int32(types.T_uint64), Width: 64, Enumvalues: "no,yes"}
	require.False(t, queryPublicationTruthType(set))
	require.True(t, queryPublicationTruthType(pType(types.T_uint64, 64)))
	require.True(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{GetColExpr(set, 0, 0)}}}))

	for _, tc := range []struct {
		from, to Type
		allowed  bool
	}{
		{pType(types.T_enum, 1), pType(types.T_bool, 0), false},
		{set, pType(types.T_bool, 0), false},
		{set, pType(types.T_uint64, 64), false},
		{set, set, true},
		{pType(types.T_json, 0), pType(types.T_bool, 0), false},
		{pType(types.T_varchar, 8), pType(types.T_int32, 32), false},
		{pType(types.T_varchar, 25), pType(types.T_timestamp, 0), false},
		{pType(types.T_datetime, 0), pType(types.T_timestamp, 0), false},
		{pType(types.T_varchar, 25), pType(types.T_char, 10), false},
		{pType(types.T_varchar, 8), pType(types.T_char, 16), true},
		{pType(types.T_bool, 0), pType(types.T_bool, 0), true},
		{pType(types.T_any, 0), pType(types.T_bool, 0), true},
		{pType(types.T_int32, 32), pType(types.T_bool, 0), true},
		{pType(types.T_int32, 32), pType(types.T_decimal128, 28), true},
	} {
		f := &Expr{Typ: tc.to, Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &ObjectRef{ObjName: "cast"},
			Args: []*Expr{{Typ: tc.from}},
		}}}
		require.Equal(t, tc.allowed, queryPublicationConversionsAreStable([]*planpb.Node{{OnList: []*Expr{f}}}))
	}

	for _, op := range []string{"and", "or", "xor", "not", "unary_mark"} {
		f := &Expr{Expr: &planpb.Expr_F{F: &planpb.Function{
			Func: &ObjectRef{ObjName: op}, Args: []*Expr{{Typ: pType(types.T_varchar, 3)}},
		}}}
		require.False(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{f}}}))
		f.GetF().Args[0].Typ = set
		require.False(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{f}}}))
		f.GetF().Args[0].Typ = pType(types.T_bool, 0)
		require.True(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{f}}}))
	}
}

type queryPublicationTestContext struct {
	*MockCompilerContext
}

func (ctx queryPublicationTestContext) ResolveQueryPublicationSource(meta *SubscriptionMeta, name string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
	return ctx.resolve(meta.DbName, name, snapshot)
}

func TestQueryPublicationRejectsSessionDependentSetTruth(t *testing.T) {
	for _, mode := range []string{"", "MATRIXONE_NATIVE"} {
		mock, proc := mysqlModeOptimizer(t)
		mock.ctxt.sqlModeOverride = &mode
		proc.GetSessionInfo().MatrixOneNativeMode = mode != ""
		ctx := queryPublicationTestContext{MockCompilerContext: &mock.ctxt}
		table := mock.ctxt.tables["enum_order_t"]
		table.DbId = 123
		table.TableType = catalog.SystemOrdinaryRel
		meta := &SubscriptionMeta{DbName: "sales", Name: "export", QueryDatabaseId: table.DbId}

		for _, test := range []struct {
			sql     string
			wantErr bool
		}{
			{"select id from enum_order_t where not (s)", true},
			{"select id from enum_order_t where !s", true},
			{"select not s as truth_value from enum_order_t", true},
			{"select id from enum_order_t where s and id = 1", true},
			{"select s and id = 1 as truth_value from enum_order_t", true},
			{"select id from enum_order_t where id = 1 or s", true},
			{"select id from enum_order_t where s xor id = 1", true},
			{"select s from enum_order_t where s = 'red'", false},
			{"select s from enum_order_t where s = 1", false},
			{"select id from enum_order_t where not id", false},
		} {
			stmts, err := mysql.ParseWithSQLMode(t.Context(), test.sql, 1, mysql.SessionSQLModeForParser(mode))
			require.NoError(t, err, "%s under %q", test.sql, mode)
			def, err := BuildQueryPublicationDefinition(ctx, stmts[0].(*tree.Select), meta, 1, mode, 4)
			stmts[0].Free()
			if test.wantErr {
				require.ErrorContains(t, err, "session-dependent", "%s under %q", test.sql, mode)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s under %q: %v", test.sql, mode, err)
			} else {
				require.NoError(t, err, "%s under %q", test.sql, mode)
				require.Len(t, def.Columns, 1)
			}
		}
	}
}

func TestQueryPublicationEmptyEnumLabelDisplay(t *testing.T) {
	display, err := makeEnumOrSetDisplayValue(t.Context(), GetColExpr(Type{Id: int32(types.T_enum)}, 1, 0))
	require.NoError(t, err)
	adapter := display.GetF()
	require.NotNil(t, adapter)
	require.Equal(t, moEnumCastIndexToValueFun, adapter.GetFunc().GetObjName())
	require.True(t, queryPublicationConversionsAreStable([]*planpb.Node{{ProjectList: []*Expr{display}}}))

	// A zero-width string column is not proof that a cast cannot truncate it.
	require.False(t, queryPublicationCastIsStable(
		GetColExpr(Type{Id: int32(types.T_char)}, 1, 0), Type{Id: int32(types.T_varchar), Width: 1}))
}

func TestQueryPublicationOutputProtectsMetadataAndLocks(t *testing.T) {
	typ := Type{Id: int32(types.T_int32), NotNullable: true}
	base := &planpb.Node{NodeType: planpb.Node_TABLE_SCAN, QueryPublicationRef: 1,
		TableDef: &TableDef{Name: "private_table", DbName: "private_db",
			Cols: []*ColDef{{Name: "private_col", Typ: Type{Id: typ.Id, NotNullable: true, AutoIncr: true}, Primary: true}}}}
	output := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{0},
		ProjectList:            []*Expr{GetColExpr(typ, 0, 0)},
		QueryPublicationOutput: &planpb.QueryPublicationOutput{Reference: 1, ColumnNames: []string{"exported"}},
	}
	outer := &planpb.Node{NodeType: planpb.Node_PROJECT, Children: []int32{1}, ProjectList: []*Expr{GetColExpr(typ, 0, 0)}}
	q := &Query{StmtType: planpb.Query_SELECT, Steps: []int32{2}, Nodes: []*planpb.Node{base, output, outer}, Headings: []string{"outer_alias"},
		QueryPublicationReferences: []*planpb.QueryPublicationReference{{SubscriptionName: "local", PublicationName: "public"}}}
	p := &Plan{Plan: &planpb.Plan_Query{Query: DeepCopyQuery(q)}}
	cols := GetResultColumnsFromPlan(p)
	require.Len(t, cols, 1)
	col := cols[0]
	require.Equal(t, "outer_alias", col.Name)
	require.Equal(t, "exported", col.OriginName)
	require.Equal(t, "local", col.DbName)
	require.Equal(t, "public", col.OriginTblName)
	require.False(t, col.Primary)
	require.False(t, col.Unique)
	require.False(t, col.Typ.AutoIncr)
	require.True(t, col.Typ.NotNullable)

	require.Nil(t, findResultColumnSourceAtNode(q, 0, &ColRef{ColPos: 0}, make(map[int32]bool), false))
	ctx := NewMockCompilerContext2(gomock.NewController(t))
	ctx.EXPECT().GetContext().Return(context.Background()).AnyTimes()
	b := &QueryBuilder{compCtx: ctx, qry: q, ctxByNode: make([]*BindContext, len(q.Nodes))}
	for _, root := range []int32{0, 1, 2} {
		targets, err := b.collectLockTargets(root, nil, lockpb.LockMode_Exclusive)
		require.ErrorContains(t, err, "locking reads of a query publication")
		require.Empty(t, targets)
	}
}
