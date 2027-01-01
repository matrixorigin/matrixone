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

package embed

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaterializedViewGroupedSetComparison(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		ctx := t.Context()
		conn := sequenceConn(t, ctx, c, 0)
		exec := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		exec("create database mv_set_comparison")
		defer exec("drop database mv_set_comparison")
		exec("use mv_set_comparison")
		exec("create table src(id int primary key, k int, lhs set('a','b'), rhs set('b','a'), u bigint unsigned, v bigint unsigned)")
		exec("insert into src values (1,7,'a','a',0,0),(2,8,'a','a',0,0)")
		setQuery := "select k, count(*) n from src where lhs = rhs group by k"
		_, err := conn.ExecContext(ctx, "create materialized view invalid_fast refresh fast on change as "+setQuery)
		require.ErrorContains(t, err, "MV_FAST_UNSUPPORTED_SET_SOURCE_TYPE")
		exec("create materialized view set_counts refresh force on change as " + setQuery)
		defer exec("drop materialized view set_counts")
		exec("create materialized view uint_counts refresh fast on change as select k, count(*) n from src where u = v group by k")
		defer exec("drop materialized view uint_counts")

		checkGroups := func(view string, want7, want8 int) {
			t.Helper()
			require.EventuallyWithT(t, func(check *assert.CollectT) {
				var groups, n7, n8 int
				err := conn.QueryRowContext(ctx, "select count(*), coalesce(sum(case when k=7 then n else 0 end),0), coalesce(sum(case when k=8 then n else 0 end),0) from "+view).Scan(&groups, &n7, &n8)
				require.NoError(check, err)
				require.Equal(check, []int{2, want7, want8}, []int{groups, n7, n8})
			}, time.Minute, 250*time.Millisecond, view)
		}
		checkGroups("set_counts", 1, 1)
		checkGroups("uint_counts", 1, 1)
		// Each unsigned pair mirrors the stored SET bitmaps. Member comparison
		// accepts only the row in group 7, bitmap comparison only the row in group 8.
		exec("insert into src values (3,7,'a','a',1,2),(4,8,'a','b',1,1),(5,7,NULL,NULL,NULL,NULL)")
		checkGroups("set_counts", 2, 1)
		checkGroups("uint_counts", 1, 2)
	})
}
