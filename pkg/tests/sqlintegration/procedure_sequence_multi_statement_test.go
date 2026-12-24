// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestProcedureSequenceMultiStatementRequest(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer func() { _ = db.Close() }()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer func() {
			if err := conn.Close(); err != nil {
				t.Errorf("close pinned connection: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Errorf("close connection pool: %v", err)
			}
			cleanupSQLIntegration(t, cn, "drop database if exists issue35638_multistmt")
		}()

		exec := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		exec("create database issue35638_multistmt")
		exec("use issue35638_multistmt")
		exec("create sequence s as bigint start with 1 no cycle")
		exec("create procedure p_next() 'begin select NEXTVAL(''s''); end'")

		type resultSet struct {
			columnCount int
			rows        [][]string
		}
		queryAll := func(statement string) []resultSet {
			t.Helper()
			rows, err := conn.QueryContext(ctx, statement)
			require.NoError(t, err, statement)
			defer func() { _ = rows.Close() }()

			var sets []resultSet
			for {
				columns, err := rows.Columns()
				require.NoError(t, err, statement)
				set := resultSet{columnCount: len(columns)}
				for rows.Next() {
					values := make([]sql.NullString, len(columns))
					destinations := make([]any, len(columns))
					for i := range values {
						destinations[i] = &values[i]
					}
					require.NoError(t, rows.Scan(destinations...), statement)
					row := make([]string, len(columns))
					for i, value := range values {
						require.True(t, value.Valid, statement)
						row[i] = value.String
					}
					set.rows = append(set.rows, row)
				}
				require.NoError(t, rows.Err(), statement)
				sets = append(sets, set)
				if !rows.NextResultSet() {
					require.NoError(t, rows.Err(), statement)
					break
				}
			}
			require.NoError(t, rows.Close(), statement)
			return sets
		}
		requireRow := func(sets []resultSet, index int, want ...string) {
			t.Helper()
			require.Greater(t, len(sets), index)
			require.Len(t, sets[index].rows, 1)
			require.Equal(t, want, sets[index].rows[0])
		}
		state := func(want ...string) {
			t.Helper()
			sets := queryAll("select CURRVAL('s'), LASTVAL(), last_seq_num, is_called from s")
			require.Len(t, sets, 1)
			requireRow(sets, 0, want...)
		}

		// Seed the caller's sequence snapshot in an earlier request.
		sets := queryAll("select NEXTVAL('s')")
		require.Len(t, sets, 1)
		requireRow(sets, 0, "1")

		// database/sql exposes the procedure row and final SELECT as row-producing
		// result sets; CALL's trailing OK packet is not exposed as a Rows result set.
		sets = queryAll("CALL p_next(); SELECT CURRVAL('s'), LASTVAL();")
		require.Len(t, sets, 2)
		requireRow(sets, 0, "2")
		requireRow(sets, 1, "2", "2")
		state("2", "2", "2", "1")

		// Separate requests are the positive control and advance exactly once.
		sets = queryAll("CALL p_next()")
		require.Len(t, sets, 1)
		requireRow(sets, 0, "3")
		state("3", "3", "3", "1")

		// A preceding direct NEXTVAL must not let the final SELECT republish its
		// older snapshot after CALL returns 5.
		sets = queryAll("SELECT NEXTVAL('s'); CALL p_next(); SELECT CURRVAL('s'), LASTVAL();")
		require.Len(t, sets, 3)
		requireRow(sets, 0, "4")
		requireRow(sets, 1, "5")
		requireRow(sets, 2, "5", "5")
		require.Equal(t, sets[1].rows[0][0], sets[2].rows[0][0])
		require.Equal(t, sets[1].rows[0][0], sets[2].rows[0][1])
		state("5", "5", "5", "1")
	})
}
