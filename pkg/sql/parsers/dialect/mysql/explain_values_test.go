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

package mysql

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestExplainStandaloneValues(t *testing.T) {
	tests := []struct {
		name    string
		sql     string
		analyze bool
	}{
		{name: "plain", sql: "EXPLAIN VALUES ROW(1,'a'),ROW(2,'b')"},
		{name: "verbose", sql: "EXPLAIN VERBOSE VALUES ROW(1,'a'),ROW(2,'b')"},
		{name: "analyze", sql: "EXPLAIN ANALYZE VALUES ROW(1,'a'),ROW(2,'b')", analyze: true},
		{name: "analyze verbose", sql: "EXPLAIN ANALYZE VERBOSE VALUES ROW(1,'a'),ROW(2,'b')", analyze: true},
		{name: "json", sql: "EXPLAIN FORMAT=JSON VALUES ROW(1,'a'),ROW(2,'b')"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), tt.sql, 1)
			require.NoError(t, err)

			var inner tree.Statement
			switch explain := stmt.(type) {
			case *tree.ExplainStmt:
				require.False(t, tt.analyze)
				inner = explain.Statement
			case *tree.ExplainAnalyze:
				require.True(t, tt.analyze)
				inner = explain.Statement
			default:
				t.Fatalf("unexpected statement type %T", stmt)
			}

			values, ok := inner.(*tree.ValuesStatement)
			require.True(t, ok, "unexpected explained statement type %T", inner)
			require.Len(t, values.Rows, 2)
			require.Len(t, values.Rows[0], 2)
			require.Len(t, values.Rows[1], 2)
		})
	}
}
