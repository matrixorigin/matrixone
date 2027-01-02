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
	"encoding/hex"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func TestPublicDateCastReplayReleased429(t *testing.T) {
	// Raw HEX(att_default) and HEX(extra_info), captured on the official
	// v4.2.9 build 6c05e42, in independently authored tables with id INT PK.
	for _, tc := range []struct {
		name, ddl, wire, owner string
		ordinary               bool
	}{
		{"folded DEFAULT", "create table d_old(id int primary key,d date default (cast('990101' as date)))", "0A0A0A04083210011202080112182863617374282739393031303127206173206461746529291801", "default for column d", false},
		{"trimmed DEFAULT", "create table d_trimmed(id int primary key,d date default (cast(' 990101 ' as date)))", "0A0A0A040832100112020801121A28636173742827203939303130312027206173206461746529291801", "default for column d", false},
		{"nested DEFAULT", "create table d_nested(id int primary key,d int default (year(cast('990101' as date))))", "0A170A1108161001202028FFFFFFFFFFFFFFFFFF0112020801121E2879656172286361737428273939303130312720617320646174652929291801", "default for column d", false},
		{"concat DEFAULT", "create table d_concat(id int primary key,d date default (cast(concat('99','0101') as date)))", "0A0A0A0408321001120208011224286361737428636F6E63617428273939272C2027303130312729206173206461746529291801", "default for column d", false},
		{"ordinary DEFAULT", "create table d_plain(id int primary key,d date default (cast('1999-01-01' as date)))", "0A0C0A04083210011204709AC52C121C28636173742827313939392D30312D303127206173206461746529291801", "", true},
		{"invalid DEFAULT", "create table d_invalid(id int primary key,d date default (cast('010229' as date)))", "0A0A0A04083210011202080112182863617374282730313032323927206173206461746529291801", "", true},
		{"CHECK", "create table c_old(id int primary key,v varchar(12),constraint ck_compact check(cast(v as date) is null))", "080250804058800292016D0A0A636B5F636F6D7061637412440A04080A10013A3C0A0F20808080809003420669736E756C6C12290A0208323A230A0D2080808080D002420463617374120A0A04083D200C2A02100112060A0208325A001A196361737428607660206173206461746529206973206E756C6C", "CHECK constraint ck_compact", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			target := tableDumpDDLCreate(t, ctx, tc.ddl)
			historical := DeepCopyTableDef(target, true)
			wire, err := hex.DecodeString(tc.wire)
			require.NoError(t, err)
			if len(target.Checks) != 0 {
				var extra api.SchemaExtra
				require.NoError(t, extra.Unmarshal(wire))
				require.Len(t, extra.Checks, 1)
				cast := extra.Checks[0].Check.GetF().Args[0]
				require.Equal(t, function.EncodeOverloadID(function.CAST, 0), cast.GetF().Func.Obj)
				require.False(t, cast.GetF().SyntaxExplicitCast)
				historical.Checks = extra.Checks
			} else {
				var saved plan.Default
				require.NoError(t, saved.Unmarshal(wire))
				require.True(t, saved.NullAbility)
				require.True(t, isGeneratedExpressionDefault(&saved))
				require.NotNil(t, saved.Expr.GetLit())
				if !tc.ordinary {
					require.True(t, saved.Expr.GetLit().Isnull)
				}
				historical.Cols[1].Default = &saved
			}
			original := proto.Clone(historical).(*plan.TableDef)
			for _, route := range []string{"show", "context-free"} {
				t.Run(route, func(t *testing.T) {
					var sql string
					var stmt tree.Statement
					if route == "show" {
						var parents []*ObjectRef
						var db *ObjectRef
						sql, stmt, parents, db, err = ConstructCreateTableSQLWithDependencies(ctx, historical, nil)
						if err != nil {
							require.Empty(t, parents)
							require.Nil(t, db)
						}
					} else {
						sql, stmt, err = ConstructCreateTableSQL(nil, historical, nil, false, nil)
					}
					if stmt != nil {
						defer stmt.Free()
					}
					if !tc.ordinary {
						if sql != "" {
							t.Logf("导出 SQL 十六进制 %x", sql)
						}
						require.ErrorContains(t, err, tc.owner)
						require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
						require.Empty(t, sql)
						require.Nil(t, stmt)
						return
					}
					require.NoError(t, err)
					rebuilt := tableDumpDDLCreate(t, ctx, sql)
					got := rebuilt.Cols[1].Default
					saved := historical.Cols[1].Default
					require.Equal(t, saved.NullAbility, got.NullAbility)
					require.True(t, isGeneratedExpressionDefault(got))
					require.Equal(t, int32(types.T_date), got.Expr.Typ.Id)
					if got.Expr.GetLit() == nil {
						// An invalid current cast can stay executable to retain
						// its diagnostics. Compare to ordinary authoring and
						// leave the historical NULL write oracle to native SQL.
						require.True(t, saved.Expr.GetLit().Isnull)
						require.True(t, sameTableDumpBoundExpression(target.Cols[1].Default.Expr, got.Expr))
						return
					}
					require.Equal(t, saved.Expr.GetLit().Isnull, got.Expr.GetLit().Isnull)
					require.Equal(t, saved.Expr.GetLit().GetDateval(), got.Expr.GetLit().GetDateval())
				})
			}
			if tc.name == "folded DEFAULT" || tc.name == "CHECK" {
				t.Run("current context-free", func(t *testing.T) {
					sql, stmt, err := ConstructCreateTableSQL(nil, target, nil, false, nil)
					if stmt != nil {
						defer stmt.Free()
					}
					require.NoError(t, err)
					require.NotEmpty(t, sql)
					t.Logf("导出 SQL 十六进制 %x", sql)
					rebuilt := tableDumpDDLCreate(t, ctx, sql)
					if len(target.Checks) != 0 {
						require.True(t, sameTableDumpBoundExpression(target.Checks[0].Check, rebuilt.Checks[0].Check))
					} else {
						require.True(t, sameTableDumpBoundExpression(target.Cols[1].Default.Expr, rebuilt.Cols[1].Default.Expr))
					}
				})
			}
			require.True(t, proto.Equal(original, historical))
		})
	}
}
