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

// Keep registration of GPU plugins local to this test binary. ASYNC and
// the ISCP barrier exercise their real DDL without launching CUDA kernels.
package renameindex_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	_ "github.com/matrixorigin/matrixone/pkg/vectorindex/cagra/plugin"
	_ "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfpq/plugin"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	code := m.Run()
	if err := embed.CloseBaseClusterTests(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}

type session struct {
	ctx  context.Context
	conn *sql.Conn
}

func (s session) exec(t *testing.T, q string) {
	t.Helper()
	_, err := s.conn.ExecContext(s.ctx, q)
	require.NoError(t, err, q)
}

// Read the constraint bytes independently of the planner, then check the
// actual catalog payload of each backing table, including typed session_vars.
func (s session) members(t *testing.T, table, name string) map[string]*plan.IndexDef {
	t.Helper()
	var id uint64
	var data []byte
	require.NoError(t, s.conn.QueryRowContext(s.ctx, "select rel_id, `constraint` from mo_catalog.mo_tables where reldatabase=database() and relname=?", table).Scan(&id, &data))
	var ct engine.ConstraintDef
	require.NoError(t, ct.UnmarshalBinary(data))
	defs := make(map[string]*plan.IndexDef)
	for _, c := range ct.Cts {
		if indexes, ok := c.(*engine.IndexDef); ok {
			for _, idx := range indexes.Indexes {
				if idx.IndexName == name {
					require.NotEmpty(t, idx.IndexTableName)
					defs[idx.IndexTableName] = idx
				}
			}
		}
	}
	require.Len(t, defs, 2)
	rows, err := s.conn.QueryContext(s.ctx, "select index_table_name,algo_table_type,algo_params from mo_catalog.mo_indexes where table_id=? and name=?", id, name)
	require.NoError(t, err)
	defer rows.Close()
	seen := make(map[string]bool)
	for rows.Next() {
		var physical, kind, params string
		require.NoError(t, rows.Scan(&physical, &kind, &params))
		idx := defs[physical]
		require.NotNil(t, idx)
		require.Equal(t, idx.IndexAlgoTableType, kind)
		assert.JSONEq(t, idx.IndexAlgoParams, params, "catalog and constraint diverged for %s.%s (%s)", table, name, kind)
		seen[physical] = true
	}
	require.NoError(t, rows.Err())
	require.Len(t, seen, len(defs))
	return defs
}

func TestRenameIndexIncludeReindex(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=10s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		s := session{ctx, conn}
		if fault.Enable() {
			defer fault.Disable()
		}
		remove, err := objectio.InjectCDCExecutor("applyISCPLog")
		require.NoError(t, err)
		defer func() {
			removed, err := remove()
			require.NoError(t, err)
			require.True(t, removed)
		}()
		s.exec(t, "create database rename_include")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
			defer stop()
			_, err := db.ExecContext(cleanup, "drop database rename_include")
			require.NoError(t, err)
		}()
		s.exec(t, "use rename_include")
		s.exec(t, "set experimental_ivfpq_index=1, experimental_cagra_index=1, ivfpq_threads_build=6")
		const rename = "rename column c_i32 to renamed_i32"
		for _, tc := range []struct{ table, algo, opts, key, value, clause string }{
			{"forward", "ivfpq", "lists=2 m=8 bits_per_code=8", catalog.IndexAlgoParamLists, "4", "rename index ix to iy, " + rename + ", alter reindex iy ivfpq lists=4"},
			{"reverse_order", "ivfpq", "lists=2 m=8 bits_per_code=8", catalog.IndexAlgoParamLists, "4", "alter reindex ix ivfpq lists=4, rename key ix to mid_ix, rename index mid_ix to iy, rename index spare to ix, " + rename},
			{"graph_case", "cagra", "intermediate_graph_degree=16 graph_degree=8 itopk_size=32", catalog.GraphDegree, "12", rename + ", rename index ix to iy, alter reindex iy cagra graph_degree=12"},
		} {
			t.Run(tc.table, func(t *testing.T) {
				s.exec(t, "create table "+tc.table+" (id bigint primary key, v vecf32(8), c_i32 int, c_i64 bigint, c_f32 float, c_f64 double, key spare(c_i64))")
				values := make([]string, 0, 20)
				for i := 1; i <= 20; i++ {
					values = append(values, fmt.Sprintf("(%[1]d,'[%[1]d,%[1]d,%[1]d,%[1]d,%[1]d,%[1]d,%[1]d,%[1]d]',%[1]d,%[1]d0,%[1]d.25,%[1]d.5)", i))
				}
				s.exec(t, "insert into "+tc.table+" values "+strings.Join(values, ","))
				s.exec(t, "create index ix using "+tc.algo+" on "+tc.table+"(v) op_type 'vector_l2_ops' "+tc.opts+" quantization 'float16' async include (c_i32,c_i64,c_f32,c_f64)")
				before := s.members(t, tc.table, "ix")
				alter := "alter table " + tc.table + " "
				q := alter + tc.clause + ", algorithm=inplace"
				s.exec(t, "begin")
				defer func() { _, _ = conn.ExecContext(ctx, "rollback") }()
				// The split DDL is the control. Read both representations before
				// rolling it back and exercising the same clauses in one ALTER.
				for _, clause := range strings.Split(tc.clause, ", ") {
					s.exec(t, alter+clause)
				}
				split := s.members(t, tc.table, "iy")
				s.exec(t, "rollback")
				require.Equal(t, before, s.members(t, tc.table, "ix"))
				s.exec(t, "begin")
				s.exec(t, q)
				s.exec(t, "rollback")
				require.Equal(t, before, s.members(t, tc.table, "ix"))
				_, e := conn.ExecContext(ctx, alter+tc.clause+", alter reindex iy "+tc.algo+" ef_search=32, algorithm=inplace")
				require.ErrorContains(t, e, "not supported")
				require.Equal(t, before, s.members(t, tc.table, "ix"))
				s.exec(t, q)
				after := s.members(t, tc.table, "iy")
				require.Equal(t, split, after)
				for physical, idx := range after {
					old := before[physical]
					require.NotNil(t, old)
					require.Equal(t, []string{"renamed_i32", "c_i64", "c_f32", "c_f64"}, idx.IncludedColumns)
					var expected, got map[string]any
					require.NoError(t, json.Unmarshal([]byte(old.IndexAlgoParams), &expected))
					require.NoError(t, json.Unmarshal([]byte(idx.IndexAlgoParams), &got))
					require.NotEmpty(t, expected["session_vars"])
					expected[tc.key] = tc.value
					columns, ok := expected[catalog.IncludedColumns].(string)
					require.True(t, ok)
					expected[catalog.IncludedColumns] = strings.Replace(columns, "c_i32", "renamed_i32", 1)
					require.Equal(t, expected, got)
				}

				// A dropped member's pending column rename must not affect a
				// new index taking over the logical name.
				s.exec(t, alter+"rename key iy to retired, rename column renamed_i32 to again, drop index retired, add index retired(c_f32), algorithm=inplace")
				var backing, params string
				require.NoError(t, conn.QueryRowContext(ctx, "select distinct index_table_name, coalesce(algo_params,'') from mo_catalog.mo_indexes "+
					"where name='retired' and table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname=?)", tc.table).Scan(&backing, &params))
				require.NotContains(t, before, backing)
				require.NotContains(t, params, catalog.IncludedColumns)
			})
		}
	})
}
