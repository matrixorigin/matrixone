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

package dml

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestSetCollation(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		db, _ := openBranchTestDatabase(t, cluster)
		db.SetMaxOpenConns(1)
		t.Run("case insensitive", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table set_ci(s set('a','b') collate utf8mb4_general_ci)")
			execSQLDB(t, ctx, db, "insert into set_ci values ('a,b')")
			var display string
			var equal, like, derived, numeric int
			err := db.QueryRowContext(ctx, "select s,s='A,B',s like 'A%',concat(s,'')='A,B',s+0 from set_ci").Scan(&display, &equal, &like, &derived, &numeric)
			require.NoError(t, err)
			require.Equal(t, "a,b", display)
			require.Equal(t, []int{1, 1, 1, 3}, []int{equal, like, derived, numeric})
		})
		t.Run("binary member identity", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table set_bin(s set('a','A') collate utf8mb4_bin)")
			execSQLDB(t, ctx, db, "insert into set_bin values ('a'),('A'),('a,A')")
			rows, err := db.QueryContext(ctx, "select s,s+0,s='A' from set_bin order by s+0")
			require.NoError(t, err)
			defer rows.Close()
			for _, expected := range []struct {
				display string
				ordinal int
				equal   int
			}{{"a", 1, 0}, {"A", 2, 1}, {"a,A", 3, 0}} {
				require.True(t, rows.Next())
				var display string
				var ordinal, equal int
				require.NoError(t, rows.Scan(&display, &ordinal, &equal))
				require.Equal(t, expected.display, display)
				require.Equal(t, expected.ordinal, ordinal)
				require.Equal(t, expected.equal, equal)
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
	})
}
