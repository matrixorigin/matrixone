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
	"testing"

	"github.com/stretchr/testify/require"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestFormatAnalyzeStatusTableNameResolvesDatabaseAndTable(t *testing.T) {
	unqualified := tree.NewTableName("t", tree.ObjectNamePrefix{}, nil)
	qualified := tree.NewTableName("t", tree.ObjectNamePrefix{SchemaName: "tdb", ExplicitSchema: true}, nil)
	sessionWithDefaultDB := func(db string, remap map[string]string) *Session {
		return &Session{feSessionImpl: feSessionImpl{
			txnCompileCtx: &TxnCompilerContext{dbName: db, execCtx: &ExecCtx{remapDb: remap}},
		}}
	}

	for _, tc := range []struct {
		name string
		ses  *Session
		tbl  *tree.TableName
		obj  *planpb.ObjectRef
		def  *planpb.TableDef
		want string
	}{
		{
			name: "resolved object and definition win",
			ses:  sessionWithDefaultDB("cur", nil),
			tbl:  qualified,
			obj:  &planpb.ObjectRef{SchemaName: "objdb"},
			def:  &planpb.TableDef{Name: "Stored"},
			want: "objdb.Stored",
		},
		{
			name: "empty object schema falls back to statement schema",
			ses:  sessionWithDefaultDB("cur", nil),
			tbl:  qualified,
			obj:  &planpb.ObjectRef{},
			def:  &planpb.TableDef{Name: "Stored"},
			want: "tdb.Stored",
		},
		{
			name: "unqualified table uses current database",
			ses:  sessionWithDefaultDB("cur", nil),
			tbl:  unqualified,
			want: "cur.t",
		},
		{
			name: "current database follows remap",
			ses:  sessionWithDefaultDB("src", map[string]string{"src": "dst"}),
			tbl:  unqualified,
			def:  &planpb.TableDef{},
			want: "dst.t",
		},
		{
			name: "no database yields bare table name",
			ses:  sessionWithDefaultDB("", nil),
			tbl:  unqualified,
			want: "t",
		},
		{
			name: "no compiler context yields bare table name",
			ses:  &Session{},
			tbl:  qualified,
			want: "t",
		},
		{
			name: "nothing resolved",
			ses:  sessionWithDefaultDB("cur", nil),
			want: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, formatAnalyzeStatusTableName(tc.ses, tc.tbl, tc.obj, tc.def))
		})
	}
}
