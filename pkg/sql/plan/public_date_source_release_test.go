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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestPublicDateCastReplayReleasedSourceDomain(t *testing.T) {
	// Bytes read directly from mo_catalog.mo_columns in v4.2.9 (6c05e42).
	for _, tc := range []struct {
		name, definition, wire string
		reject                 bool
	}{
		{"numeric", "varchar(20) default (cast(990101 as date))", "0A0C0A06083D10012014120208011216286361737428393930313031206173206461746529291801", true},
		{"ordinary", "varchar(20) default (cast(19990101 as date))", "0A160A06083D10012014120C5A0A313939392D30312D303112182863617374283139393930313031206173206461746529291801", false},
		{"six zeros", "date default (cast(concat('00','0000') as date))", "0A0A0A0408321001120208011224286361737428636F6E63617428273030272C2027303030302729206173206461746529291801", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			compiler := newTestCompiler(t, false)
			fresh := tableDumpDDLCreate(t, compiler, "create table t(id int primary key,d "+tc.definition+")")
			historical := DeepCopyTableDef(fresh, true)
			wire, err := hex.DecodeString(tc.wire)
			require.NoError(t, err)
			var saved plan.Default
			require.NoError(t, saved.Unmarshal(wire))
			require.NotNil(t, saved.Expr.GetLit())
			require.True(t, isGeneratedExpressionDefault(&saved))
			require.Equal(t, tc.reject, saved.Expr.GetLit().Isnull)
			historical.Cols[1].Default = &saved
			for _, withContext := range []bool{true, false} {
				name := "direct"
				if withContext {
					name = "show"
				}
				t.Run(name, func(t *testing.T) {
					if !tc.reject {
						rebuilt := publicDateReplayRoundTrip(t, compiler, historical, withContext)
						require.Equal(t, "1999-01-01", rebuilt.Cols[1].Default.Expr.GetLit().GetSval())
						return
					}
					var sql string
					var stmt tree.Statement
					var err error
					if withContext {
						var parents []*ObjectRef
						var database *ObjectRef
						sql, stmt, parents, database, err = ConstructCreateTableSQLWithDependencies(compiler, historical, nil)
						if err != nil {
							require.Empty(t, parents)
							require.Nil(t, database)
						}
					} else {
						sql, stmt, err = ConstructCreateTableSQL(nil, historical, nil, false, nil)
					}
					if stmt != nil {
						defer stmt.Free()
					}
					if sql != "" {
						t.Logf("released SQL hex=%x", sql)
					}
					require.ErrorContains(t, err, "default for column d")
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
					require.Empty(t, sql)
					require.Nil(t, stmt)
				})
			}
		})
	}
}
