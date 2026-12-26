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
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestMySQLRoutineR5GuaranteedReads(t *testing.T) {
	for _, tc := range []struct {
		expr  string
		reads bool
	}{
		{"null + (j is null)", false},
		{"length(j) - (null)", false},
		{"(1 + (null / 2)) * length(j)", false},
		{"length(j) / null", false},
		{"null % length(j)", false},
		{"1 between 2 and length(j)", false},
		{"(1,length(j)) not between (2,3) and (4,5)", false},
		{"1 in (1,length(j))", false},
		{"1 not in (1,length(j))", false},
		{"((1,length(j))) = (2,3)", false},
		{"(1,length(j)) in ((2,3),(3,4))", false},
		{"(length(j) + 1) * 2", true},
		{"length(j) between 1 and 2", true},
		{"length(j) in (1,2)", true},
		{"1 = length(j)", true},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
				"create function f(x varchar(32)) returns int begin declare j json; set j=x; return "+tc.expr+"; end", 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = CompileSQLRoutine(t.Context(), stmt.(*tree.CreateFunction), "")
			if tc.reads {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "unused assignment to routine variable j")
			}
		})
	}
}
