// Copyright 2023 Matrix Origin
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
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func newAutoIncrementAlterOptimizer() *MockOptimizer {
	mock := NewMockOptimizer(false)
	mock.ctxt.objects["auto_incr_t"] = &ObjectRef{
		SchemaName: "constraint_test",
		ObjName:    "auto_incr_t",
	}
	mock.ctxt.tables["auto_incr_t"] = &TableDef{
		TableType: catalog.SystemOrdinaryRel,
		TblId:     24532,
		Name:      "auto_incr_t",
		Cols: []*ColDef{
			{
				ColId:   0,
				Name:    "id",
				Primary: true,
				Typ: plan.Type{
					Id:       int32(types.T_uint64),
					AutoIncr: true,
				},
				Default: &plan.Default{},
			},
			{
				ColId:   1,
				Name:    "v",
				Typ:     plan.Type{Id: int32(types.T_int32)},
				Default: &plan.Default{},
			},
		},
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: "id",
			Cols:        []uint64{0},
			Names:       []string{"id"},
		},
	}
	return mock
}

func TestAlterTableAutoIncrementPlan(t *testing.T) {
	for _, tc := range []struct {
		sql        string
		wantOffset uint64
		wantCopy   bool
	}{
		{sql: `ALTER TABLE constraint_test.auto_incr_t AUTO_INCREMENT = 100;`, wantOffset: 99},
		{sql: `ALTER TABLE constraint_test.auto_incr_t AUTO_INCREMENT = 0;`, wantOffset: 0},
		{sql: `ALTER TABLE constraint_test.auto_incr_t AUTO_INCREMENT = 100, ALGORITHM = COPY;`, wantOffset: 99, wantCopy: true},
		{sql: `ALTER TABLE constraint_test.auto_incr_t ADD COLUMN c int, AUTO_INCREMENT = 100;`, wantOffset: 99, wantCopy: true},
		{sql: `ALTER TABLE constraint_test.auto_incr_t MODIFY COLUMN v BIGINT FIRST, AUTO_INCREMENT = 500;`, wantOffset: 499, wantCopy: true},
		{sql: `ALTER TABLE constraint_test.auto_incr_t CHANGE COLUMN v payload BIGINT, AUTO_INCREMENT = 500;`, wantOffset: 499, wantCopy: true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			p, err := buildSingleStmt(newAutoIncrementAlterOptimizer(), t, tc.sql)
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			if tc.wantCopy {
				require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
				require.Equal(t, tc.wantOffset, alter.CopyTableDef.AutoIncrOffset)
				require.Len(t, alter.Actions, 1)
				require.Equal(t, tc.wantOffset, alter.Actions[0].GetAlterAutoIncrement().NewOffset)
				copied := DeepCopyPlan(p)
				require.Equal(t, tc.wantOffset,
					copied.GetDdl().GetAlterTable().Actions[0].GetAlterAutoIncrement().NewOffset)
				return
			}
			require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			require.Len(t, alter.Actions, 1)
			require.Equal(t, tc.wantOffset, alter.Actions[0].GetAlterAutoIncrement().NewOffset)
			copied := DeepCopyPlan(p)
			require.NotEmpty(t, alter.RawSQL)
			require.Equal(t, alter.RawSQL, copied.GetDdl().GetAlterTable().RawSQL)
			require.Equal(t, tc.wantOffset,
				copied.GetDdl().GetAlterTable().Actions[0].GetAlterAutoIncrement().NewOffset)
		})
	}
}

func TestReviewAutoIncrementNoUserColumn(t *testing.T) {
	for _, suffix := range []string{"", ", algorithm=copy", ", comment='keep'", ", add column extra int"} {
		mock := newAutoIncrementAlterOptimizer()
		mock.ctxt.tables["auto_incr_t"].Cols[0].Typ.AutoIncr = false
		p, err := buildSingleStmt(mock, t, "alter table constraint_test.auto_incr_t auto_increment=10"+suffix)
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		for _, a := range alter.Actions {
			require.Nil(t, a.GetAlterAutoIncrement())
		}
		switch suffix {
		case ", add column extra int":
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			require.NotNil(t, FindColumn(alter.CopyTableDef.Cols, "extra"))
		case ", comment='keep'":
			require.Len(t, alter.Actions, 1)
			require.Equal(t, "keep", alter.Actions[0].GetAlterComment().NewComment)
		default:
			require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			require.Empty(t, alter.Actions)
		}
	}
}

func TestReviewRenameAutoIncrementCopy(t *testing.T) {
	for _, options := range []string{"rename column id to k, auto_increment=500", "auto_increment=500, rename column id to k"} {
		mock := newAutoIncrementAlterOptimizer()
		mock.ctxt.tables["auto_incr_t"].Cols[0].OriginName = "id"
		p, err := buildSingleStmt(mock, t, "alter table constraint_test.auto_incr_t "+options)
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
		require.True(t, FindColumn(alter.CopyTableDef.Cols, "k").Typ.AutoIncr)
		require.Equal(t, uint64(499), alter.CopyTableDef.AutoIncrOffset)
		require.Contains(t, alter.InsertTmpDataSql, "`id`")
	}
}

func TestAlterTable1(t *testing.T) {
	//sql := "ALTER TABLE t1 ADD (d TIMESTAMP, e INT not null);"
	//sql := "ALTER TABLE t1 ADD d INT NOT NULL PRIMARY KEY;"
	sql := "ALTER TABLE t1 MODIFY b INT;"
	mock := NewMockOptimizer(false)
	logicPlan, err := buildSingleStmt(mock, t, sql)
	if err != nil {
		t.Fatalf("%+v", err)
	}
	outPutPlan(logicPlan, true, t)
}

func TestInvisibleColumnClausesAreRejected(t *testing.T) {
	tests := []string{
		`CREATE TABLE visibility_create_invisible (id INT, secret INT INVISIBLE);`,
		`ALTER TABLE t1 ADD COLUMN secret INT INVISIBLE;`,
		`ALTER TABLE t1 MODIFY COLUMN b INT INVISIBLE;`,
		`ALTER TABLE t1 CHANGE COLUMN b b INT INVISIBLE;`,
		`ALTER TABLE t1 ALTER COLUMN b SET INVISIBLE;`,
	}

	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			_, err := buildSingleStmt(NewMockOptimizer(false), t, sql)
			require.ErrorContains(t, err, "not supported: invisible columns")
		})
	}
}

func TestExplicitVisibleColumnClausesRemainSupported(t *testing.T) {
	for _, sql := range []string{
		`CREATE TABLE visibility_create_visible (id INT VISIBLE);`,
		`ALTER TABLE t1 ALTER COLUMN b SET VISIBLE;`,
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := buildSingleStmt(NewMockOptimizer(false), t, sql)
			require.NoError(t, err)
		})
	}
}

func TestAlterTableAddColumns(t *testing.T) {
	mock := NewMockOptimizer(false)
	// CREATE TABLE t1 (a INTEGER, b CHAR(10));
	sqls := []string{
		`ALTER TABLE t1 ADD d TIMESTAMP;`,
		//`ALTER TABLE t1 ADD (d TIMESTAMP, e INT not null);`,
		//`ALTER TABLE t2 ADD c INT PRIMARY KEY;`,
		//`ALTER TABLE t2 ADD c INT PRIMARY KEY PRIMARY KEY;`,
		//`ALTER TABLE t2 ADD c INT PRIMARY KEY PRIMARY KEY PRIMARY KEY;`,
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestAlterTableCopyPreservesFinalColumnReplacementIdentity(t *testing.T) {
	for _, sql := range []string{
		`ALTER TABLE t1 DROP COLUMN b, ADD COLUMN b INT;`,
		`ALTER TABLE t1 RENAME COLUMN b TO tmp, DROP COLUMN tmp, ADD COLUMN b INT;`,
		`ALTER TABLE t1 DROP COLUMN b, ADD COLUMN tmp INT, RENAME COLUMN tmp TO b;`,
	} {
		t.Run(sql, func(t *testing.T) {
			logicPlan, err := buildSingleStmt(NewMockOptimizer(false), t, sql)
			assert.NoError(t, err)

			alter := logicPlan.GetDdl().GetAlterTable()
			oldCol := FindColumn(alter.TableDef.Cols, "b")
			newCol := FindColumn(alter.CopyTableDef.Cols, "b")
			if assert.NotNil(t, oldCol) && assert.NotNil(t, newCol) {
				assert.NotEqual(t,
					[]uint64{oldCol.ColId, uint64(oldCol.Seqnum)},
					[]uint64{newCol.ColId, uint64(newCol.Seqnum)},
				)
				_, mapped := alter.ChangeTblColIdMap[oldCol.ColId]
				assert.False(t, mapped)
			}
		})
	}
}

func TestAlterTableCopyPreservesSourceAcrossChainedRename(t *testing.T) {
	logicPlan, err := buildSingleStmt(NewMockOptimizer(false), t,
		`ALTER TABLE t1 ALGORITHM=COPY, DROP PRIMARY KEY, ADD PRIMARY KEY(b), DROP COLUMN a, RENAME COLUMN b TO tmp, RENAME COLUMN tmp TO a;`)
	if !assert.NoError(t, err) {
		return
	}
	alter := logicPlan.GetDdl().GetAlterTable()
	oldKey := FindColumn(alter.TableDef.Cols, "a")
	oldSource := FindColumn(alter.TableDef.Cols, "b")
	newKey := FindColumn(alter.CopyTableDef.Cols, "a")
	if !assert.NotNil(t, oldKey) || !assert.NotNil(t, oldSource) || !assert.NotNil(t, newKey) {
		return
	}
	assert.NotEqual(t, oldKey.ColId, newKey.ColId)
	assert.Equal(t, oldSource.ColId, newKey.ColId)
	_, mappedOldKey := alter.ChangeTblColIdMap[oldKey.ColId]
	assert.False(t, mappedOldKey)
	if source, ok := alter.ChangeTblColIdMap[oldSource.ColId]; assert.True(t, ok) && assert.NotNil(t, source) {
		assert.Equal(t, "a", source.Name)
	}
}

func TestAlterTableCopyPreservesExistingColumnIdentity(t *testing.T) {
	for _, tc := range []struct {
		sql              string
		finalName        string
		expectsChangeMap bool
	}{
		{`ALTER TABLE t1 ALGORITHM=COPY, MODIFY COLUMN b VARCHAR(20);`, "b", true},
		{`ALTER TABLE t1 RENAME COLUMN b TO bb;`, "bb", false},
		{`ALTER TABLE t1 ALGORITHM=COPY, RENAME COLUMN b TO bb, MODIFY COLUMN a BIGINT;`, "bb", true},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			logicPlan, err := buildSingleStmt(NewMockOptimizer(false), t, tc.sql)
			assert.NoError(t, err)

			alter := logicPlan.GetDdl().GetAlterTable()
			oldCol := FindColumn(alter.TableDef.Cols, "b")
			newCol := FindColumn(alter.CopyTableDef.Cols, tc.finalName)
			if assert.NotNil(t, oldCol) && assert.NotNil(t, newCol) {
				assert.Equal(t, oldCol.ColId, newCol.ColId)
				assert.Equal(t, oldCol.Seqnum, newCol.Seqnum)
				if tc.expectsChangeMap {
					mapped, ok := alter.ChangeTblColIdMap[oldCol.ColId]
					if assert.True(t, ok, "change map: %#v", alter.ChangeTblColIdMap) {
						assert.Equal(t, tc.finalName, mapped.Name)
					}
				}
			}
		})
	}
}

func TestAlterTableRejectsNonGeometrySRIDAttribute(t *testing.T) {
	mock := NewMockOptimizer(false)

	tests := []struct {
		name string
		sql  string
	}{
		{
			name: "add non-geometry srid column",
			sql:  "alter table t1 add column d int srid 4326;",
		},
		{
			name: "modify non-geometry srid column",
			sql:  "alter table t1 modify column b int srid 4326;",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := buildSingleStmt(mock, t, tt.sql)
			assert.ErrorContains(t, err, "SRID is only supported for GEOMETRY columns")
		})
	}
}

func TestBuildNotNullColumnValGeometry(t *testing.T) {
	tests := []struct {
		name string
		typ  plan.Type
		want string
	}{
		{
			name: "point",
			typ:  *geometryPlanType(types.T_geometry, "POINT", 0, false),
			want: "st_geomfromtext('POINT EMPTY')",
		},
		{
			name: "point with srid",
			typ:  *geometryPlanType(types.T_geometry, "POINT", 4326, true),
			want: "st_geomfromtext('POINT EMPTY', 4326)",
		},
		{
			name: "generic geometry",
			typ:  *geometryPlanType(types.T_geometry, "GEOMETRY", 0, false),
			want: "st_geomfromtext('GEOMETRYCOLLECTION EMPTY')",
		},
		{
			name: "multipolygon with srid",
			typ:  *geometryPlanType(types.T_geometry, "MULTIPOLYGON", 0, true),
			want: "st_geomfromtext('MULTIPOLYGON EMPTY', 0)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			col := &ColDef{Name: "g", Typ: tt.typ}
			assert.Equal(t, tt.want, buildNotNullColumnVal(col))
		})
	}
}

func Test_checkChangeTypeCompatible(t *testing.T) {
	type args struct {
		ctx    context.Context
		origin *plan.Type
		to     *plan.Type
	}

	tests := []struct {
		name    string
		args    args
		wantErr assert.ErrorAssertionFunc
	}{
		{
			name: "binary to json still rejected for ddl",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_binary)},
				to:     &plan.Type{Id: int32(types.T_json)},
			},
			wantErr: assert.Error,
		},
		{
			name: "varchar to json remains allowed for ddl",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_varchar)},
				to:     &plan.Type{Id: int32(types.T_json)},
			},
			wantErr: assert.NoError,
		},
		{
			name: "int to json rejected for ddl despite expression cast support",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_int32)},
				to:     &plan.Type{Id: int32(types.T_json)},
			},
			wantErr: assert.Error,
		},
		{
			name: "test3",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_enum)},
				to:     &plan.Type{Id: int32(types.T_varchar)},
			},
			wantErr: assert.NoError,
		},
		{
			name: "test4",
			args: args{
				ctx:    context.Background(),
				origin: &plan.Type{Id: int32(types.T_varchar)},
				to:     &plan.Type{Id: int32(types.T_enum)},
			},
			wantErr: assert.NoError,
		},
		{
			name: "geometry subtype mismatch",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 0, false),
				to:     geometryPlanType(types.T_geometry, "LINESTRING", 0, false),
			},
			wantErr: assert.Error,
		},
		{
			name: "geometry generic target accepts subtype",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 0, false),
				to:     geometryPlanType(types.T_geometry, "GEOMETRY", 0, false),
			},
			wantErr: assert.NoError,
		},
		{
			name: "geometry identical subtype",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 0, false),
				to:     geometryPlanType(types.T_geometry, "POINT", 0, false),
			},
			wantErr: assert.NoError,
		},
		{
			name: "geometry srid mismatch",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 4326, true),
				to:     geometryPlanType(types.T_geometry, "POINT", 0, true),
			},
			wantErr: assert.Error,
		},
		{
			name: "geometry identical srid",
			args: args{
				ctx:    context.Background(),
				origin: geometryPlanType(types.T_geometry, "POINT", 4326, true),
				to:     geometryPlanType(types.T_geometry, "POINT", 4326, true),
			},
			wantErr: assert.NoError,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.wantErr(t, checkChangeTypeCompatible(tt.args.ctx, tt.args.origin, tt.args.to), fmt.Sprintf("checkChangeTypeCompatible(%v, %v, %v)", tt.args.ctx, tt.args.origin, tt.args.to))
		})
	}
}

func buildSingleStmt(opt Optimizer, t *testing.T, sql string) (*Plan, error) {
	statements, err := mysql.Parse(opt.CurrentContext().GetContext(), sql, 1)
	if err != nil {
		return nil, err
	}
	// this sql always return single statement
	context := opt.CurrentContext()
	plan, err := BuildPlan(context, statements[0], false)
	if plan != nil {
		testDeepCopy(plan)
	}
	return plan, err
}

// TestAlterTableVarcharLengthBumped tests the isVarcharLengthBumped function.
func TestAlterTableVarcharLengthBumped(t *testing.T) {
	tests := []struct {
		name     string
		clause   *tree.AlterTableModifyColumnClause
		tableDef *TableDef
		wantOk   bool
		wantErr  bool
	}{
		{
			name: "varchar length increased",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "varchar length decreased",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  50,
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},
		{
			name: "column not found",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col_not_exist"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: true,
		},
		{
			name: "different type",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "char",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},
		{
			name: "position changed",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
				},
				Position: &tree.ColumnPosition{
					Typ:            tree.ColumnPositionAfter,
					RelativeColumn: tree.NewUnresolvedColName("col2"),
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
					{
						Name:  "col2",
						ColId: 2,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},
		{
			name: "with null attribute matching",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeNull{Is: false},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: false,
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},
		{
			name: "with null attribute dropped",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeNull{Is: true},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: false,
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},

		{
			name: "with null attribute add not null",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeNull{Is: false},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: true,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},

		{
			name: "with comment or default attributes",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeComment{
							CMT: tree.NewStrVal("default value: test"),
						},
						&tree.AttributeDefault{
							Expr: tree.NewStrVal("test"),
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: true,
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},

		{
			name: "with on update attribute",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeOnUpdate{
							Expr: tree.NewStrVal("CURRENT_TIMESTAMP"),
						},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: true,
						},
						OnUpdate: &plan.OnUpdate{
							OriginString: "CURRENT_TIMESTAMP",
						},
					},
				},
			},
			wantOk:  true,
			wantErr: false,
		},

		{
			name: "with key attribute",
			clause: &tree.AlterTableModifyColumnClause{
				NewColumn: &tree.ColumnTableDef{
					Name: tree.NewUnresolvedColName("col1"),
					Type: &tree.T{
						InternalType: tree.InternalType{
							FamilyString: "varchar",
							Oid:          uint32(defines.MYSQL_TYPE_VARCHAR),
							DisplayWith:  200,
						},
					},
					Attributes: []tree.ColumnAttribute{
						&tree.AttributeNull{Is: true},
						&tree.AttributeKey{},
					},
				},
			},
			tableDef: &TableDef{
				Cols: []*ColDef{
					{
						Name:  "col1",
						ColId: 1,
						Typ: plan.Type{
							Id:    int32(types.T_varchar),
							Width: 100,
						},
						Default: &plan.Default{
							NullAbility: true,
						},
					},
				},
			},
			wantOk:  false,
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			ok, err := isInplaceModifyColumn(ctx, tt.clause, tt.tableDef, nil)
			if (err != nil) != tt.wantErr {
				t.Errorf("isVarcharLengthBumped() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if ok != tt.wantOk {
				t.Errorf("isVarcharLengthBumped() = %v, want %v", ok, tt.wantOk)
			}
		})
	}
}

func TestAlterTableInplaceColumnCollation(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "CREATE TABLE t (c1 VARCHAR(10) COLLATE utf8mb4_bin, u VARCHAR(10) COLLATE utf8mb4_unicode_ci)"
	built, err := buildSingleStmt(mock, t, ddl)
	require.NoError(t, err)
	table := built.GetDdl().GetCreateTable().GetTableDef()
	table.Createsql = ddl
	mock.ctxt.objects["t"] = &ObjectRef{SchemaName: "tpch", ObjName: "t"}
	mock.ctxt.tables["t"] = table

	for _, step := range []struct {
		sql   string
		scale int32
		want  map[string]string
		show  string
	}{
		{
			sql:   "ALTER TABLE t RENAME COLUMN c1 TO c2, ALGORITHM=INPLACE",
			scale: types.UTF8MB4BinColumnScale,
			want:  map[string]string{"c2": "utf8mb4_bin", "u": "utf8mb4_unicode_ci"},
			show:  "when 'c2' then 'utf8mb4_bin'",
		},
		{
			sql:  "ALTER TABLE t MODIFY COLUMN c2 VARCHAR(10), ALGORITHM=INPLACE",
			want: map[string]string{"u": "utf8mb4_unicode_ci"},
			show: "when 'c2' then 'utf8_bin'",
		},
	} {
		built, err := buildSingleStmt(mock, t, step.sql)
		require.NoError(t, err)
		alter := built.GetDdl().GetAlterTable()
		require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
		require.Empty(t, alter.CreateTmpTableSql)
		table = alter.CopyTableDef
		require.NotNil(t, table)
		require.Nil(t, FindColumn(table.Cols, "c1"))
		require.Equal(t, step.scale, FindColumn(table.Cols, "c2").Typ.Scale)
		declared, _ := declaredColumnCollations(t.Context(), table)
		require.Equal(t, step.want, declared)
		require.Contains(t, showColumnCollationSQL(t.Context(), table), step.show)
		require.Contains(t, table.Defs[0].GetProperties().GetProperties(),
			&plan.Property{Key: catalog.SystemRelAttr_CreateSQL, Value: table.Createsql})
		mock.ctxt.tables["t"] = table
	}
}

func TestInplaceModifyInheritsTextMatcher(t *testing.T) {
	const ddl = "create table inherit_t(id int primary key, v varchar(10) collate utf8mb4_bin, k varchar(10) collate utf8mb4_bin unique) collate utf8mb4_general_ci"
	mock := NewMockOptimizer(true)
	src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91509)
	src.TableDef.Createsql = ddl

	built, err := runOneStmt(mock, t, "alter table inherit_t modify v varchar(10), algorithm=inplace")
	require.NoError(t, err)
	alter := built.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
	require.Empty(t, alter.CreateTmpTableSql)
	target := alter.CopyTableDef
	col := FindColumn(target.Cols, "v")
	require.Equal(t, types.EnumCollationGeneralCI, col.Typ.EnumEncoding)
	require.Zero(t, col.Typ.Scale)
	require.Contains(t, showColumnCollationSQL(t.Context(), target), "when 'v' then 'utf8mb4_general_ci'")
	require.EqualValues(t, types.UTF8MB4BinColumnScale, FindColumn(src.TableDef.Cols, "v").Typ.Scale)

	// The same transition on a UNIQUE column must rebuild its key.
	_, err = runOneStmt(mock, t, "alter table inherit_t modify k varchar(10), algorithm=inplace")
	require.ErrorContains(t, err, "requires ALGORITHM=COPY")
}

func TestAlterTableInplaceModifyGeneratedColumnDependency(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "CREATE TABLE t (c VARCHAR(10) COLLATE utf8mb4_unicode_ci, g VARCHAR(10) AS (c) STORED)"
	built, err := buildSingleStmt(mock, t, ddl)
	require.NoError(t, err)
	table := built.GetDdl().GetCreateTable().GetTableDef()
	table.Createsql = ddl
	mock.ctxt.objects["t"] = &ObjectRef{SchemaName: "tpch", ObjName: "t"}
	mock.ctxt.tables["t"] = table

	// Without the explicit collation, MODIFY also changes the matcher and
	// must not take the storage-compatible width-only path.
	_, err = buildSingleStmt(mock, t, "ALTER TABLE t MODIFY c VARCHAR(12), ALGORITHM=INPLACE")
	require.ErrorContains(t, err, "this operation requires ALGORITHM=COPY")

	// Preserve the matcher to reach the generated-column dependency check.
	_, err = buildSingleStmt(mock, t, "ALTER TABLE t MODIFY c VARCHAR(12) COLLATE utf8mb4_unicode_ci, ALGORITHM=INPLACE")
	require.ErrorContains(t, err, "Cannot modify column 'c': generated column 'g' depends on it")
}

func TestAlterTableAlgorithmValidation(t *testing.T) {
	mock := NewMockOptimizer(false)

	t.Run("COPY with matching ALGORITHM", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=COPY, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=DEFAULT, ADD COLUMN x INT;`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})

	t.Run("COPY with conflicting ALGORITHM", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=INPLACE, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=INSTANT, DROP COLUMN b;`,
		}
		runTestShouldError(mock, t, sqls)
	})

	t.Run("INPLACE-eligible operations accept ALGORITHM=INPLACE and ALGORITHM=INSTANT", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=INPLACE, ADD INDEX idx_a(a);`,
			`ALTER TABLE t1 ALGORITHM=INSTANT, ADD INDEX idx_a(a);`,
			`ALTER TABLE t1 ALGORITHM=DEFAULT, ADD INDEX idx_a(a);`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})

	t.Run("INPLACE-eligible ADD INDEX accepts ALGORITHM=COPY", func(t *testing.T) {
		_, err := buildSingleStmt(mock, t,
			`ALTER TABLE t1 ALGORITHM=COPY, ADD INDEX idx_a(a);`)
		require.NoError(t, err)
	})

	t.Run("COPY with LOCK=NONE", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 LOCK=NONE, ADD COLUMN x INT;`,
		}
		runTestShouldError(mock, t, sqls)
	})

	t.Run("COPY with LOCK=SHARED/EXCLUSIVE", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 LOCK=SHARED, ADD COLUMN x INT;`,
			`ALTER TABLE t1 LOCK=EXCLUSIVE, ADD COLUMN x INT;`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})

	t.Run("ALGORITHM conflict takes priority over LOCK", func(t *testing.T) {
		_, err := buildSingleStmt(mock, t,
			`ALTER TABLE t1 ALGORITHM=INPLACE, LOCK=NONE, ADD COLUMN x INT;`)
		assert.ErrorContains(t, err, "ALGORITHM")
	})

	t.Run("repeated ALGORITHM hints on INPLACE operation, last hint wins", func(t *testing.T) {
		// Multiple ALGORITHM clauses on an INPLACE-capable ADD INDEX:
		// the last hint determines the final algorithm.
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=COPY, ALGORITHM=INPLACE, ADD INDEX idx_a(a);`,
			`ALTER TABLE t1 ALGORITHM=INSTANT, ALGORITHM=INPLACE, ADD INDEX idx_a(a);`,
			`ALTER TABLE t1 ALGORITHM=INPLACE, ALGORITHM=DEFAULT, ADD INDEX idx_a(a);`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})

	t.Run("repeated ALGORITHM hints on INPLACE operation, last hint COPY accepted", func(t *testing.T) {
		// ALGORITHM=INPLACE then ALGORITHM=COPY on ADD INDEX: last hint (COPY)
		// routes through buildAlterTableCopy.
		_, err := buildSingleStmt(mock, t,
			`ALTER TABLE t1 ALGORITHM=INPLACE, ALGORITHM=COPY, ADD INDEX idx_a(a);`)
		require.NoError(t, err)
	})

	t.Run("repeated ALGORITHM hints on COPY-required operation, non-COPY rejected", func(t *testing.T) {
		// ADD COLUMN requires COPY. All non-COPY hints are rejected against
		// the stable requiredAlgorithm, regardless of what prior hints set.
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=INSTANT, ALGORITHM=INPLACE, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=INPLACE, ALGORITHM=COPY, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=COPY, ALGORITHM=INSTANT, ADD COLUMN x INT;`,
		}
		runTestShouldError(mock, t, sqls)
	})

	t.Run("repeated ALGORITHM hints on COPY-required operation, all COPY passes", func(t *testing.T) {
		sqls := []string{
			`ALTER TABLE t1 ALGORITHM=COPY, ALGORITHM=COPY, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=DEFAULT, ALGORITHM=COPY, ADD COLUMN x INT;`,
			`ALTER TABLE t1 ALGORITHM=COPY, ALGORITHM=DEFAULT, ADD COLUMN x INT;`,
		}
		runTestShouldPass(mock, t, sqls, false, false)
	})
}

func addedIndexForTest(t *testing.T, alter *plan.AlterTable) *plan.AlterTableAddIndex {
	t.Helper()
	for _, action := range alter.Actions {
		if added := action.GetAddIndex(); added != nil {
			return added
		}
	}
	t.Fatal("missing ADD INDEX action")
	return nil
}

func TestAlterAddedIndexIncludeRename(t *testing.T) {
	const ddl = "create table inc_t(id bigint primary key, body varchar(8), v vecf32(3), tag int, priority int, other_col int) collate utf8mb4_bin"
	const prefix = "alter table inc_t modify body varchar(16), "
	const rename = "rename column tag to label"
	const fulltext = "add fulltext2 ft(body) include(priority, label)"
	const vector = "add index ix using ivfflat(v) lists=1 op_type 'vector_l2_ops' include(priority, label)"
	build := func(t *testing.T, clauses string) (*Plan, error) {
		t.Helper()
		mock := NewMockOptimizer(true)
		defaults := mock.ctxt
		mock.ctxt.ResolveVariableFunc = (&fulltext2SessionVarCompilerContext{&defaults}).ResolveVariable
		src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91508)
		src.TableDef.Createsql = ddl
		return runOneStmt(mock, t, prefix+clauses)
	}
	for _, tc := range []struct {
		name, clauses, included string
		algorithm               plan.AlterTable_AlgorithmType
	}{
		{"fulltext", rename + ", " + fulltext, "label", plan.AlterTable_COPY},
		{"index first", fulltext + ", " + rename, "label", plan.AlterTable_COPY},
		{"explicit copy", rename + ", " + fulltext + ", algorithm=copy", "label", plan.AlterTable_COPY},
		{"vector", rename + ", " + vector, "label", plan.AlterTable_COPY},
		{"unrelated", "rename column other_col to note, add fulltext2 ft(body) include(priority, tag)", "tag", plan.AlterTable_INPLACE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			built, err := build(t, tc.clauses)
			require.NoError(t, err)
			alter := built.GetDdl().GetAlterTable()
			require.Equal(t, tc.algorithm, alter.AlgorithmType)
			indexes := addedIndexForTest(t, alter).GetIndexInfo().GetTableDef().GetIndexes()
			require.NotEmpty(t, indexes)
			for _, idx := range indexes {
				require.Equal(t, []string{"priority", tc.included}, idx.IncludedColumns)
			}
		})
	}
	t.Run("obsolete name", func(t *testing.T) {
		_, err := build(t, rename+", add fulltext2 ft(body) include(tag)")
		require.ErrorContains(t, err, "INCLUDE column 'tag' is not exist")
	})
}

func TestAlterAddedIndexLocator(t *testing.T) {
	const ddl = "create table locator_t(k int, id int primary key, other_col int)"
	const rename = "rename column id to new_id"
	const add = "add index ix(k)"
	for _, tc := range []struct {
		name, clauses, locator string
		algorithm              plan.AlterTable_AlgorithmType
	}{
		{"rename first", rename + ", " + add, "new_id", plan.AlterTable_COPY},
		{"index first", add + ", " + rename, "new_id", plan.AlterTable_COPY},
		{"explicit copy", rename + ", " + add + ", algorithm=copy", "new_id", plan.AlterTable_COPY},
		{"unrelated rename", "rename column other_col to v, " + add, "id", plan.AlterTable_INPLACE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(true)
			src := registerCreateTableWithIndexesForTest(t, mock, ddl, 91507)
			src.TableDef.Createsql = ddl
			built, err := runOneStmt(mock, t, "alter table locator_t "+tc.clauses)
			require.NoError(t, err)
			alter := built.GetDdl().GetAlterTable()
			added := addedIndexForTest(t, alter)
			assert.Equal(t, tc.locator, added.OriginTablePrimaryKey)
			indexes := added.GetIndexInfo().GetTableDef().GetIndexes()
			require.Len(t, indexes, 1)
			assert.Equal(t, []string{"k", catalog.CreateAlias(tc.locator)}, indexes[0].Parts)
			require.Equal(t, tc.algorithm, alter.AlgorithmType)
		})
	}
}

func TestAlterPrimaryKeyImpactPersistsAcrossClauses(t *testing.T) {
	for _, clause := range []string{
		"modify column id bigint, add column extra int",
		"add column extra int, modify column id bigint",
		"modify column id bigint, modify column val bigint",
		"modify column id bigint, change column val value bigint",
		"modify column id bigint, alter column val set default 5",
	} {
		t.Run(clause, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			p, err := buildSingleStmt(mock, t, "alter table constraint_test.single_idx_t "+clause)
			if !assert.NoError(t, err) {
				return
			}
			alter := p.GetDdl().GetAlterTable()
			if !assert.NotNil(t, alter) || !assert.NotEmpty(t, alter.CopyTableDef.Indexes) {
				return
			}
			for _, idx := range alter.CopyTableDef.Indexes {
				assert.False(t, alter.Options.SkipIndexesCopy[idx.IndexName], idx.IndexName)
			}
		})
	}
}

func TestAlterCompositePrimaryKeyRebuildsIndexes(t *testing.T) {
	for _, clause := range []string{
		"modify column ps_partkey bigint",
		"modify column ps_suppkey bigint",
		"change column ps_suppkey renamed bigint",
		"modify column ps_partkey bigint, add column extra int",
		"drop column ps_partkey",
		"drop column ps_suppkey",
		"modify column ps_partkey bigint, rename column ps_suppkey to renamed",
	} {
		t.Run(clause, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			base := mock.ctxt.tables["partsupp"]
			// The legacy mock prepends empty entries to composite key metadata.
			base.Pkey.Names = base.Pkey.Names[2:]
			base.Pkey.Cols = base.Pkey.Cols[2:]
			base.Pkey.PkeyColName = catalog.CPrimaryKeyColName
			base.Pkey.CompPkeyCol = MakeHiddenColDefByName(catalog.CPrimaryKeyColName)
			base.Cols = append(base.Cols, base.Pkey.CompPkeyCol)
			idx := *mock.ctxt.tables["single_idx_t"].Indexes[0]
			idx.Parts = []string{"ps_availqty"}
			base.Indexes = []*plan.IndexDef{&idx}
			p, err := buildSingleStmt(mock, t, "alter table tpch.partsupp "+clause)
			if !assert.NoError(t, err) {
				return
			}
			alter := p.GetDdl().GetAlterTable()
			if !assert.NotNil(t, alter) || !assert.Len(t, alter.CopyTableDef.Indexes, 1) {
				return
			}
			assert.False(t, alter.Options.SkipIndexesCopy[idx.IndexName])
		})
	}
}

func TestAlterCopyIndexControls(t *testing.T) {
	for _, table := range []string{"single_idx_t", "fake_pk_t"} {
		t.Run(table, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			base := mock.ctxt.tables[table]
			// Add a distinct ordinary/unique index while retaining the fixture's index.
			idx := *mock.ctxt.tables["single_idx_t"].Indexes[0]
			if table == "single_idx_t" {
				idx = *mock.ctxt.tables["fake_pk_t"].Indexes[0]
				idx.Parts = []string{"id"}
			} else {
				idx.Parts = []string{"a"}
			}
			idx.IndexTableName = "extra_hidden"
			base.Indexes = append(base.Indexes, &idx)
			base.Cols = append(base.Cols, &ColDef{Name: "payload", ColId: 100, Seqnum: 100, Typ: plan.Type{Id: int32(types.T_varchar), Width: 10}, Default: &plan.Default{NullAbility: true}})
			p, err := buildSingleStmt(mock, t, "alter table constraint_test."+table+" modify column payload varchar(20), algorithm=copy")
			if !assert.NoError(t, err) {
				return
			}
			alter := p.GetDdl().GetAlterTable()
			if !assert.NotNil(t, alter) || !assert.Len(t, alter.CopyTableDef.Indexes, 2) {
				return
			}
			for _, index := range alter.CopyTableDef.Indexes {
				assert.True(t, alter.Options.SkipIndexesCopy[index.IndexName], index.IndexName)
			}
			if table == "fake_pk_t" {
				assert.Equal(t, 2, strings.Count(alter.InsertTmpDataSql, "`"+catalog.FakePrimaryKeyColName+"`"))
			}
		})
	}
}

func TestAlterCopyPrimaryKeyDefaultPreservesIndexes(t *testing.T) {
	for _, clause := range []string{
		"alter column id set default 5, add column extra int",
		"add column extra int, alter column id set default 5",
		"alter column id drop default, add column extra int",
	} {
		t.Run(clause, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			base := mock.ctxt.tables["single_idx_t"]
			idx := *base.Indexes[0]
			idx.IndexName = "idx_id"
			idx.Parts = []string{"id"}
			idx.IndexTableName = "extra_hidden"
			base.Indexes = append(base.Indexes, &idx)
			p, err := buildSingleStmt(mock, t, "alter table constraint_test.single_idx_t "+clause)
			if !assert.NoError(t, err) {
				return
			}
			alter := p.GetDdl().GetAlterTable()
			for _, index := range base.Indexes {
				assert.True(t, alter.Options.SkipIndexesCopy[index.IndexName], index.IndexName)
			}
		})
	}
}

func TestAlterCopyRebuildsGeneratedColumnIndexes(t *testing.T) {
	for _, generated := range []string{"id", "val"} {
		t.Run(generated, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			base := mock.ctxt.tables["single_idx_t"]
			col := FindColumn(base.Cols, generated)
			col.GeneratedCol = &plan.GeneratedCol{OriginString: "1", Expr: &plan.Expr{}, IsStored: true}
			idx := *base.Indexes[0]
			idx.IndexName = "idx_id"
			idx.Parts = []string{"id"}
			idx.IndexTableName = "extra_hidden"
			base.Indexes = append(base.Indexes, &idx)
			p, err := buildSingleStmt(mock, t, "alter table constraint_test.single_idx_t add column extra int")
			if !assert.NoError(t, err) {
				return
			}
			alter := p.GetDdl().GetAlterTable()
			assert.False(t, alter.Options.SkipIndexesCopy["idx_val"])
			assert.Equal(t, generated != "id", alter.Options.SkipIndexesCopy["idx_id"])
		})
	}
}

func TestAlterPrimaryKeyDropControls(t *testing.T) {
	for _, triple := range []bool{false, true} {
		t.Run(fmt.Sprintf("triple=%v", triple), func(t *testing.T) {
			mock := NewMockOptimizer(false)
			base := mock.ctxt.tables["partsupp"]
			base.Pkey.Names = base.Pkey.Names[2:]
			base.Pkey.Cols = base.Pkey.Cols[2:]
			base.Pkey.PkeyColName = catalog.CPrimaryKeyColName
			base.Pkey.CompPkeyCol = MakeHiddenColDefByName(catalog.CPrimaryKeyColName)
			base.Pkey.CompPkeyCol.Primary = true
			base.Cols[0].Primary = false
			base.Cols = append(base.Cols, base.Pkey.CompPkeyCol)
			idx := *mock.ctxt.tables["single_idx_t"].Indexes[0]
			idx.Parts = []string{"ps_availqty"}
			base.Indexes = []*plan.IndexDef{&idx}
			clause := "modify column ps_partkey bigint, drop column ps_comment"
			if triple {
				base.Pkey.Names = append(base.Pkey.Names, "ps_supplycost")
				base.Pkey.Cols = append(base.Pkey.Cols, base.Cols[3].ColId)
				assert.False(t, base.Cols[3].Primary)
				assert.Equal(t, []string{"ps_partkey", "ps_suppkey", "ps_supplycost"}, base.Pkey.Names)
				clause = "drop column ps_supplycost"
			}
			p, err := buildSingleStmt(mock, t, "alter table tpch.partsupp "+clause)
			if !assert.NoError(t, err) {
				return
			}
			alter := p.GetDdl().GetAlterTable()
			if !assert.NotNil(t, alter) || !assert.Len(t, alter.CopyTableDef.Indexes, 1) {
				return
			}
			assert.False(t, alter.Options.SkipIndexesCopy[idx.IndexName])
			if triple {
				assert.Equal(t, []string{"ps_partkey", "ps_suppkey"}, alter.CopyTableDef.Pkey.Names)
				assert.Equal(t, catalog.CPrimaryKeyColName, alter.CopyTableDef.Pkey.PkeyColName)
			}
		})
	}
}

func TestStoredGeneratedIndexCopy(t *testing.T) {
	mock := NewMockOptimizer(false)
	source, err := buildTestCreateTableStmt(mock, "create table a(id int primary key, v int, doubled int generated always as (v*2) virtual, key old_v(v))")
	require.NoError(t, err)
	for i, col := range source.Cols {
		col.ColId = uint64(i + 10)
	}
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}
	const prefix = "alter table a add bill int generated always as (doubled+1) stored, add index "
	p, err := buildSingleStmt(mock, t, prefix+"by_bill(bill)")
	require.NoError(t, err)
	alter := p.GetDdl().GetAlterTable()
	require.Len(t, alter.CopyTableDef.Indexes, 2)
	require.Contains(t, alter.CreateTmpTableSql, "by_bill")
	require.False(t, alter.Options.SkipIndexesCopy["by_bill"])
	require.Len(t, source.Indexes, 1)
	for _, suffix := range []string{"OLD_V(bill)", "by_bill((bill+1))"} {
		_, err = buildSingleStmt(mock, t, prefix+suffix)
		require.Error(t, err, suffix)
	}
	for _, sql := range []string{
		"alter table a add bill int, add index by_bill(bill)",
		prefix + "by_bill(bill, v)",
		prefix + "by_bill(v)",
	} {
		_, err = buildSingleStmt(mock, t, sql)
		require.NoError(t, err, sql)
	}
	_, err = buildSingleStmt(mock, t, "alter table a add bill int generated always as (doubled+1) virtual, add index by_bill(bill)")
	require.NoError(t, err)
	_, err = buildSingleStmt(mock, t, "alter table a drop column v")
	require.ErrorContains(t, err, "depends on it")
	require.Equal(t, uint16(3108), err.(interface{ MySQLCode() uint16 }).MySQLCode())
	_, err = buildSingleStmt(mock, t, "create unique index ux on a ((abs(v)))")
	require.ErrorContains(t, err, "unique expression indexes")
}

func TestBuildAlterTableCopyAutoIncrementStructuralDDL(t *testing.T) {
	const (
		tableComment = "contains partition by and cluster by İ marker"
		colComment   = "col partition by hash(x) cluster by (y) İ"
	)
	for _, tc := range []struct {
		name        string
		partitioned bool
		clustered   bool
		unicodeCol  bool
	}{
		{name: "partitioned", partitioned: true},
		{name: "clustered", clustered: true},
		{name: "partitioned_clustered_comment_unicode", partitioned: true, clustered: true, unicodeCol: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newAutoIncrementAlterOptimizer()
			tbl := mock.ctxt.tables["auto_incr_t"]
			tbl.Cols[0].OriginName = "id"
			tbl.Cols[0].Comment = colComment
			tbl.Cols[1].OriginName = "v"
			if tc.unicodeCol {
				tbl.Cols[1].Name = "i_partition by_cluster by"
				tbl.Cols[1].OriginName = "İ_partition by_cluster by"
			}
			tbl.Defs = append(tbl.Defs, &plan.TableDef_DefType{
				Def: &plan.TableDef_DefType_Properties{
					Properties: &plan.PropertiesDef{
						Properties: []*plan.Property{
							{Key: catalog.SystemRelAttr_Comment, Value: tableComment},
						},
					},
				},
			})
			if tc.partitioned {
				tbl.Partition = &plan.Partition{}
				mock.CurrentContext().GetProcess().Base.PartitionService = &partitionMetadataTestService{
					meta: partition.PartitionMetadata{
						Method:      partition.PartitionMethod_Hash,
						Description: "hash(id)",
						Partitions:  make([]partition.Partition, 2),
					},
				}
			}
			if tc.clustered {
				tbl.ClusterBy = &plan.ClusterByDef{Name: "id"}
			}

			p, err := buildSingleStmt(mock, t, "ALTER TABLE constraint_test.auto_incr_t AUTO_INCREMENT = 500, ALGORITHM = COPY;")
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)

			stmt, err := mysql.ParseOne(context.Background(), alter.CreateTmpTableSql, 1)
			require.NoError(t, err, "rendered COPY DDL must parse cleanly: %s", alter.CreateTmpTableSql)
			defer stmt.Free()
			createStmt, ok := stmt.(*tree.CreateTable)
			require.True(t, ok)

			var gotAutoIncr uint64
			var gotComment string
			for _, opt := range createStmt.Options {
				switch o := opt.(type) {
				case *tree.TableOptionAutoIncrement:
					gotAutoIncr = o.Value
				case *tree.TableOptionComment:
					gotComment = o.Comment
				}
			}
			require.Equal(t, uint64(500), gotAutoIncr, "DDL: %s", alter.CreateTmpTableSql)
			require.Equal(t, tableComment, gotComment, "table comment must not be corrupted: %s", alter.CreateTmpTableSql)
			if tc.partitioned {
				require.NotNil(t, createStmt.PartitionOption)
			}
			if tc.clustered {
				require.NotNil(t, createStmt.ClusterByOption)
			}
			if tc.unicodeCol {
				foundUnicode := false
				for _, def := range createStmt.Defs {
					if colDef, ok := def.(*tree.ColumnTableDef); ok && colDef.Name.ColNameOrigin() == "İ_partition by_cluster by" {
						foundUnicode = true
					}
				}
				require.True(t, foundUnicode, "Unicode identifier corrupted in DDL: %s", alter.CreateTmpTableSql)
			}
		})
	}
}

func TestAlterRenameColumnPreservesPhysicalSeqnumForTAE(t *testing.T) {
	mock := newAutoIncrementAlterOptimizer()
	// Simulate ADD COLUMN FIRST: logical index 0 has Seqnum=9, while AUTO_INCREMENT
	// column "id" sits at logical index 1 with physical TAE Seqnum=3.
	mock.ctxt.tables["auto_incr_t"].Cols = []*ColDef{
		{
			ColId:      99,
			Seqnum:     9,
			Name:       "x",
			OriginName: "x",
			Typ:        plan.Type{Id: int32(types.T_int32)},
			Default:    &plan.Default{},
		},
		{
			ColId:      7,
			Seqnum:     3,
			Name:       "id",
			OriginName: "id",
			Primary:    true,
			Typ: plan.Type{
				Id:       int32(types.T_uint64),
				AutoIncr: true,
			},
			Default: &plan.Default{},
		},
	}
	mock.ctxt.tables["auto_incr_t"].Pkey = &plan.PrimaryKeyDef{
		PkeyColName: "id",
		Cols:        []uint64{7},
		Names:       []string{"id"},
	}

	p, err := buildSingleStmt(mock, t,
		"ALTER TABLE constraint_test.auto_incr_t RENAME COLUMN id TO a, RENAME COLUMN a TO b;")
	require.NoError(t, err)
	alter := p.GetDdl().GetAlterTable()
	require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)

	var renames []*plan.AlterRenameColumn
	for _, action := range alter.Actions {
		if rc := action.GetAlterRenameColumn(); rc != nil {
			renames = append(renames, rc)
		}
	}
	require.Len(t, renames, 2)
	require.Equal(t, "id", renames[0].OldName)
	require.Equal(t, "a", renames[0].NewName)
	require.Equal(t, int32(3), renames[0].SequenceNum, "must carry physical ColDef.Seqnum for TAE ApplyAlterTable")
	require.Equal(t, "a", renames[1].OldName)
	require.Equal(t, "b", renames[1].NewName)
	require.Equal(t, int32(3), renames[1].SequenceNum, "chained rename must retain physical ColDef.Seqnum for TAE")
}

func TestAlterTableAutoIncrementTypeBoundary(t *testing.T) {
	for _, tc := range []struct {
		typ   types.T
		limit uint64
	}{
		{types.T_int8, 127}, {types.T_uint8, 255},
		{types.T_int16, 32767}, {types.T_uint16, 65535},
		{types.T_int32, 2147483647}, {types.T_uint32, 4294967295},
		{types.T_int64, 9223372036854775807}, {types.T_uint64, 18446744073709551615},
	} {
		for _, alg := range []string{"INPLACE", "COPY"} {
			values := []uint64{0, tc.limit}
			if tc.limit != ^uint64(0) {
				values = append(values, tc.limit+1)
			}
			for _, value := range values {
				t.Run(fmt.Sprintf("%s/%s/%d", tc.typ, alg, value), func(t *testing.T) {
					mock := newAutoIncrementAlterOptimizer()
					mock.ctxt.tables["auto_incr_t"].Cols[0].Typ.Id = int32(tc.typ)
					_, err := buildSingleStmt(mock, t, fmt.Sprintf("ALTER TABLE constraint_test.auto_incr_t AUTO_INCREMENT=%d, ALGORITHM=%s", value, alg))
					if value > tc.limit {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
					}
				})
			}
		}
	}
}

func TestAlterTemporaryTablePlan(t *testing.T) {
	for _, tc := range []struct {
		option string
		copy   bool
	}{
		{"ADD COLUMN extra INT DEFAULT 7", true},
		{"DROP COLUMN v", true},
		{"MODIFY COLUMN v BIGINT", true},
		{"CHANGE COLUMN v value_col BIGINT", true},
		{"RENAME COLUMN v TO value_col", false},
		{"RENAME TO renamed", false},
		{"ADD INDEX idx_v(v)", false},
		{"ADD UNIQUE KEY idx_v(v)", false},
	} {
		t.Run(tc.option, func(t *testing.T) {
			mock := newAutoIncrementAlterOptimizer()
			source := mock.ctxt.tables["auto_incr_t"]
			source.IsTemporary = true
			source.TableType = catalog.SystemTemporaryTable
			source.Name = "__mo_tmp_physical_source"
			p, err := buildSingleStmt(mock, t, "ALTER TABLE constraint_test.auto_incr_t "+tc.option)
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			require.True(t, alter.TableDef.IsTemporary)
			require.Equal(t, "auto_incr_t", alter.TableDef.Name)
			require.Equal(t, "__mo_tmp_physical_source", source.Name)
			if tc.copy {
				require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
				require.Contains(t, alter.CreateTmpTableSql, "CREATE TEMPORARY TABLE")
				require.LessOrEqual(t, len(alter.CopyTableDef.Name), 64)
				require.Contains(t, alter.InsertTmpDataSql, "`auto_incr_t`")
			} else {
				require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			}
		})
	}
}

func TestAlterTemporaryTableRenameDestination(t *testing.T) {
	for _, temporary := range []bool{false, true} {
		for _, option := range []string{"RENAME TO destination", "ADD COLUMN extra INT, RENAME TO destination"} {
			t.Run(fmt.Sprintf("temporary=%v/%s", temporary, option), func(t *testing.T) {
				mock := newAutoIncrementAlterOptimizer()
				source := mock.ctxt.tables["auto_incr_t"]
				source.IsTemporary = true
				source.TableType = catalog.SystemTemporaryTable
				dest := DeepCopyTableDef(source, true)
				dest.Name = "destination"
				dest.IsTemporary = temporary
				mock.ctxt.tables["destination"] = dest
				mock.ctxt.objects["destination"] = &ObjectRef{SchemaName: "constraint_test", ObjName: "destination"}
				p, err := buildSingleStmt(mock, t, "ALTER TABLE constraint_test.auto_incr_t "+option)
				if temporary {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrTableAlreadyExists), "%v", err)
					return
				}
				require.NoError(t, err)
				require.Empty(t, p.GetDdl().GetAlterTable().UpdateFkSqls)
			})
		}
	}
}

func TestAlterTemporaryTableUnsupported(t *testing.T) {
	for _, stmt := range []string{
		"ALTER TABLE constraint_test.auto_incr_t ADD CONSTRAINT fk FOREIGN KEY(v) REFERENCES other(id)",
		"ALTER TABLE constraint_test.auto_incr_t DROP FOREIGN KEY fk",
		"ALTER TABLE constraint_test.auto_incr_t RENAME TO a, RENAME TO b",
		"RENAME TABLE constraint_test.auto_incr_t TO destination",
	} {
		t.Run(stmt, func(t *testing.T) {
			mock := newAutoIncrementAlterOptimizer()
			source := mock.ctxt.tables["auto_incr_t"]
			source.IsTemporary = true
			source.TableType = catalog.SystemTemporaryTable
			_, err := buildSingleStmt(mock, t, stmt)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
		})
	}
}

func TestAlterTemporaryTableRenameIndexMetadata(t *testing.T) {
	for _, tc := range []struct {
		name, oldColumn, newColumn string
		temporary, secondary       bool
	}{
		{"temp_secondary", "v", "v2", true, true},
		{"temp_primary_with_secondary", "id", "id2", true, true},
		{"temp_primary_only", "id", "id2", true, false},
		{"permanent_control", "v", "v2", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newAutoIncrementAlterOptimizer()
			source := mock.ctxt.tables["auto_incr_t"]
			source.DbName = "constraint_test"
			for _, col := range source.Cols {
				col.OriginName = col.Name
			}
			source.IsTemporary = tc.temporary
			if tc.temporary {
				source.TableType = catalog.SystemTemporaryTable
				source.Name = "__mo_tmp_physical_source"
			}
			if tc.secondary {
				source.Indexes = []*plan.IndexDef{{
					IndexName: "idx_v", Parts: []string{"v", catalog.CreateAlias("id")},
					IndexTableName: "physical_index", TableExist: true, Visible: true,
				}}
			}
			p, err := buildSingleStmt(mock, t, fmt.Sprintf(
				"ALTER TABLE constraint_test.auto_incr_t RENAME COLUMN %s TO %s", tc.oldColumn, tc.newColumn))
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			require.Equal(t, source.TblId, alter.TableDef.TblId)
			updates := strings.Join(alter.UpdateFkSqls, "\n")
			require.Contains(t, updates, fmt.Sprintf(
				"update `mo_catalog`.`mo_indexes` set column_name = '%s' where table_id = %d and column_name = '%s'",
				tc.newColumn, source.TblId, tc.oldColumn))
			if tc.temporary {
				require.NotContains(t, updates, "mo_foreign_keys")
			} else {
				require.Contains(t, updates, "mo_foreign_keys")
			}
		})
	}
}

type tempAlterLowerCaseContext struct {
	CompilerContext
	lower int64
}

func (c tempAlterLowerCaseContext) GetLowerCaseTableNames() int64 {
	return c.lower
}

func TestAlterTemporaryTableRenameSchema(t *testing.T) {
	newTempContext := func(defaultDB string, lower int64, temporary bool) CompilerContext {
		mock := newAutoIncrementAlterOptimizer()
		mock.ctxt.SetDefaultDatabase(defaultDB)
		source := mock.ctxt.tables["auto_incr_t"]
		source.DbName = "constraint_test"
		source.IsTemporary = temporary
		if temporary {
			source.TableType = catalog.SystemTemporaryTable
			source.Name = "__mo_tmp_physical_source"
		}
		return tempAlterLowerCaseContext{CompilerContext: mock.CurrentContext(), lower: lower}
	}

	buildWithLower := func(t *testing.T, sql, defaultDB string, lower int64, temporary bool) (*Plan, error) {
		t.Helper()
		cctx := newTempContext(defaultDB, lower, temporary)
		stmts, err := mysql.Parse(cctx.GetContext(), sql, lower)
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		defer stmts[0].Free()
		return BuildPlan(cctx, stmts[0], false)
	}

	for _, tc := range []struct {
		name        string
		sql         string
		defaultDB   string
		lower       int64
		temporary   bool
		wantErr     bool
		wantCopy    bool
		wantNewName string
	}{
		{
			name:      "reject_standalone_cross_db",
			sql:       "ALTER TABLE constraint_test.auto_incr_t RENAME TO other_db.u",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_rename_as_cross_db",
			sql:       "ALTER TABLE constraint_test.auto_incr_t RENAME AS other_db.u",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_bare_rename_cross_db",
			sql:       "ALTER TABLE constraint_test.auto_incr_t RENAME other_db.u",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_same_table_name_cross_db",
			sql:       "ALTER TABLE constraint_test.auto_incr_t RENAME TO other_db.auto_incr_t",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_inplace_hint_cross_db",
			sql:       "ALTER TABLE constraint_test.auto_incr_t RENAME TO other_db.u, ALGORITHM=INPLACE",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_copy_hint_cross_db",
			sql:       "ALTER TABLE constraint_test.auto_incr_t RENAME TO other_db.u, ALGORITHM=COPY",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_copy_combined_cross_db",
			sql:       "ALTER TABLE constraint_test.auto_incr_t ADD COLUMN extra INT, RENAME TO other_db.u",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_copy_combined_same_table_cross_db",
			sql:       "ALTER TABLE constraint_test.auto_incr_t ADD COLUMN extra INT, RENAME TO other_db.auto_incr_t",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_unqualified_source_cross_db",
			sql:       "ALTER TABLE auto_incr_t RENAME TO other_db.u",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_default_db_matches_other_dest",
			sql:       "ALTER TABLE constraint_test.auto_incr_t RENAME TO other_db.u",
			defaultDB: "other_db",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_multiple_same_schema_renames",
			sql:       "ALTER TABLE constraint_test.auto_incr_t RENAME TO constraint_test.u1, RENAME TO constraint_test.u2",
			defaultDB: "constraint_test",
			lower:     1,
			temporary: true,
			wantErr:   true,
		},
		{
			name:      "reject_case_sensitive_schema_mismatch",
			sql:       "ALTER TABLE constraint_test.auto_incr_t RENAME TO CONSTRAINT_TEST.u",
			defaultDB: "constraint_test",
			lower:     0,
			temporary: true,
			wantErr:   true,
		},
		{
			name:        "allow_unqualified_same_db",
			sql:         "ALTER TABLE constraint_test.auto_incr_t RENAME TO u_same",
			defaultDB:   "constraint_test",
			lower:       1,
			temporary:   true,
			wantNewName: "u_same",
		},
		{
			name:        "allow_unqualified_with_other_default_db",
			sql:         "ALTER TABLE constraint_test.auto_incr_t RENAME TO u_same",
			defaultDB:   "other_db",
			lower:       1,
			temporary:   true,
			wantNewName: "u_same",
		},
		{
			name:        "allow_same_schema_qualified",
			sql:         "ALTER TABLE constraint_test.auto_incr_t RENAME TO constraint_test.u_qual",
			defaultDB:   "other_db",
			lower:       1,
			temporary:   true,
			wantNewName: "u_qual",
		},
		{
			name:        "allow_same_schema_case_folded_lower1",
			sql:         "ALTER TABLE constraint_test.auto_incr_t RENAME TO CONSTRAINT_TEST.u_folded",
			defaultDB:   "constraint_test",
			lower:       1,
			temporary:   true,
			wantNewName: "u_folded",
		},
		{
			name:        "allow_same_schema_case_folded_lower2",
			sql:         "ALTER TABLE constraint_test.auto_incr_t RENAME TO CONSTRAINT_TEST.u_folded2",
			defaultDB:   "constraint_test",
			lower:       2,
			temporary:   true,
			wantNewName: "u_folded2",
		},
		{
			name:        "allow_copy_same_schema_qualified",
			sql:         "ALTER TABLE constraint_test.auto_incr_t ADD COLUMN extra INT, RENAME TO constraint_test.u_copy_qual",
			defaultDB:   "other_db",
			lower:       1,
			temporary:   true,
			wantCopy:    true,
			wantNewName: "u_copy_qual",
		},
		{
			name:        "allow_copy_unqualified_with_other_default_db",
			sql:         "ALTER TABLE constraint_test.auto_incr_t ADD COLUMN extra INT, RENAME TO u_copy_unqual",
			defaultDB:   "other_db",
			lower:       1,
			temporary:   true,
			wantCopy:    true,
			wantNewName: "u_copy_unqual",
		},
		{
			name:        "permanent_control_cross_db_unchanged",
			sql:         "ALTER TABLE constraint_test.auto_incr_t RENAME TO other_db.u",
			defaultDB:   "constraint_test",
			lower:       1,
			temporary:   false,
			wantNewName: "u",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := buildWithLower(t, tc.sql, tc.defaultDB, tc.lower, tc.temporary)
			if tc.wantErr {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
				return
			}
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, "constraint_test", alter.Database)
			if tc.wantCopy {
				require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			} else {
				require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			}
			var gotNewName string
			for _, action := range alter.Actions {
				if rename := action.GetAlterName(); rename != nil {
					gotNewName = rename.NewName
				}
			}
			require.Equal(t, tc.wantNewName, gotNewName)
		})
	}

	t.Run("direct_build_alter_table_copy_rejects_cross_db", func(t *testing.T) {
		cctx := newTempContext("constraint_test", 1, true)
		stmts, err := mysql.Parse(cctx.GetContext(),
			"ALTER TABLE constraint_test.auto_incr_t ADD COLUMN extra INT, RENAME TO other_db.u", 1)
		require.NoError(t, err)
		require.Len(t, stmts, 1)
		defer stmts[0].Free()
		alterStmt, ok := stmts[0].(*tree.AlterTable)
		require.True(t, ok)
		_, err = BuildAlterTableCopy(alterStmt, cctx, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
	})

	newMode2Context := func(getDBID func(string, *Snapshot) (uint64, error)) CompilerContext {
		mock := newAutoIncrementAlterOptimizer()
		mock.ctxt.SetDefaultDatabase("r4_case")
		mock.ctxt.objects["auto_incr_t"].SchemaName = "r4_case"
		mock.ctxt.GetDatabaseIdFunc = getDBID
		source := mock.ctxt.tables["auto_incr_t"]
		source.DbName = "r4_case"
		source.IsTemporary = true
		source.TableType = catalog.SystemTemporaryTable
		source.Name = "__mo_tmp_physical_source"
		return tempAlterLowerCaseContext{CompilerContext: mock.CurrentContext(), lower: 2}
	}

	distinctDBIDs := func(name string, _ *Snapshot) (uint64, error) {
		switch name {
		case "r4_case":
			return 101, nil
		case "R4_CASE":
			return 102, nil
		default:
			return 0, moerr.GetOkExpectedEOB()
		}
	}

	for _, tc := range []struct {
		name           string
		sql            string
		directCopy     bool
		getDBID        func(string, *Snapshot) (uint64, error)
		wantErrCode    uint16
		wantErrContain string
		wantCopy       bool
		wantNewName    string
	}{
		{
			name:        "mode2_reject_distinct_case_db_inplace",
			sql:         "ALTER TABLE r4_case.auto_incr_t RENAME TO R4_CASE.u",
			getDBID:     distinctDBIDs,
			wantErrCode: moerr.ErrNYI,
		},
		{
			name:        "mode2_reject_distinct_case_db_copy",
			sql:         "ALTER TABLE r4_case.auto_incr_t ADD COLUMN extra INT, RENAME TO R4_CASE.u",
			getDBID:     distinctDBIDs,
			wantErrCode: moerr.ErrNYI,
		},
		{
			name:        "mode2_reject_distinct_case_db_same_table_name",
			sql:         "ALTER TABLE r4_case.auto_incr_t RENAME TO R4_CASE.auto_incr_t",
			getDBID:     distinctDBIDs,
			wantErrCode: moerr.ErrNYI,
		},
		{
			name:        "mode2_reject_distinct_case_db_direct_copy",
			sql:         "ALTER TABLE r4_case.auto_incr_t ADD COLUMN extra INT, RENAME TO R4_CASE.u",
			directCopy:  true,
			getDBID:     distinctDBIDs,
			wantErrCode: moerr.ErrNYI,
		},
		{
			name: "mode2_allow_single_db_folded_eob",
			sql:  "ALTER TABLE r4_case.auto_incr_t RENAME TO R4_CASE.u_folded",
			getDBID: func(name string, _ *Snapshot) (uint64, error) {
				if name == "r4_case" {
					return 101, nil
				}
				return 0, moerr.GetOkExpectedEOB()
			},
			wantNewName: "u_folded",
		},
		{
			name: "mode2_allow_single_db_folded_bad_db",
			sql:  "ALTER TABLE r4_case.auto_incr_t ADD COLUMN extra INT, RENAME TO R4_CASE.u_folded_copy",
			getDBID: func(name string, _ *Snapshot) (uint64, error) {
				if name == "r4_case" {
					return 101, nil
				}
				return 0, moerr.NewBadDBNoCtx(name)
			},
			wantCopy:    true,
			wantNewName: "u_folded_copy",
		},
		{
			name: "mode2_allow_same_db_id_different_case",
			sql:  "ALTER TABLE r4_case.auto_incr_t RENAME TO R4_CASE.u_same_id",
			getDBID: func(_ string, _ *Snapshot) (uint64, error) {
				return 101, nil
			},
			wantNewName: "u_same_id",
		},
		{
			name: "mode2_propagate_dst_catalog_error",
			sql:  "ALTER TABLE r4_case.auto_incr_t RENAME TO R4_CASE.u",
			getDBID: func(name string, _ *Snapshot) (uint64, error) {
				if name == "R4_CASE" {
					return 0, moerr.NewInternalErrorNoCtx("dst catalog lookup failed")
				}
				return 101, nil
			},
			wantErrContain: "dst catalog lookup failed",
		},
		{
			name: "mode2_propagate_src_catalog_error",
			sql:  "ALTER TABLE r4_case.auto_incr_t RENAME TO R4_CASE.u",
			getDBID: func(name string, _ *Snapshot) (uint64, error) {
				if name == "r4_case" {
					return 0, moerr.NewInternalErrorNoCtx("src catalog lookup failed")
				}
				return 102, nil
			},
			wantErrContain: "src catalog lookup failed",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cctx := newMode2Context(tc.getDBID)
			stmts, err := mysql.Parse(cctx.GetContext(), tc.sql, 2)
			require.NoError(t, err)
			require.Len(t, stmts, 1)
			defer stmts[0].Free()
			var p *Plan
			if tc.directCopy {
				alterStmt, ok := stmts[0].(*tree.AlterTable)
				require.True(t, ok)
				p, err = BuildAlterTableCopy(alterStmt, cctx, nil)
			} else {
				p, err = BuildPlan(cctx, stmts[0], false)
			}
			if tc.wantErrCode != 0 {
				require.True(t, moerr.IsMoErrCode(err, tc.wantErrCode), "%v", err)
				return
			}
			if tc.wantErrContain != "" {
				require.ErrorContains(t, err, tc.wantErrContain)
				require.False(t, moerr.IsMoErrCode(err, moerr.ErrNYI), "%v", err)
				return
			}
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, "r4_case", alter.Database)
			if tc.wantCopy {
				require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
			} else {
				require.Equal(t, plan.AlterTable_INPLACE, alter.AlgorithmType)
			}
			var gotNewName string
			for _, action := range alter.Actions {
				if rename := action.GetAlterName(); rename != nil {
					gotNewName = rename.NewName
				}
			}
			require.Equal(t, tc.wantNewName, gotNewName)
		})
	}
}
