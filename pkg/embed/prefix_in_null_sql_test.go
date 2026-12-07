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
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestPrefixInNullCandidateOrderingSQL(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()

		for _, tc := range []struct {
			name string
			expr string
			want sql.NullBool
		}{
			{name: "prefix_null_first_match", expr: "prefix_in('abc',(NULL,'a'))", want: sql.NullBool{Bool: true, Valid: true}},
			{name: "prefix_null_last_match", expr: "prefix_in('abc',('a',NULL))", want: sql.NullBool{Bool: true, Valid: true}},
			{name: "prefix_null_first_no_match", expr: "prefix_in('abc',(NULL,'z'))", want: sql.NullBool{}},
			{name: "prefix_null_last_no_match", expr: "prefix_in('abc',('z',NULL))", want: sql.NullBool{}},
			{name: "prefix_all_null", expr: "prefix_in('abc',(NULL,NULL))", want: sql.NullBool{}},
			{name: "prefix_empty_prefix_with_null", expr: "prefix_in('abc',(NULL,''))", want: sql.NullBool{Bool: true, Valid: true}},
			{name: "prefix_null_lhs", expr: "prefix_in(NULL,('a',NULL))", want: sql.NullBool{}},
			{name: "prefix_nul_null_first", expr: "prefix_in(char(0),(NULL,char(0)))", want: sql.NullBool{Bool: true, Valid: true}},
			{name: "prefix_nul_null_last", expr: "prefix_in(char(0),(char(0),NULL))", want: sql.NullBool{Bool: true, Valid: true}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var got sql.NullBool
				require.NoError(t, db.QueryRowContext(ctx, "select "+tc.expr).Scan(&got))
				require.Equal(t, tc.want, got)
			})
		}
	})
}
