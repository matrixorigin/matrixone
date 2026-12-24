// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package issues

import (
	"context"
	"database/sql"
	"encoding/csv"
	"fmt"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func readExportLifecycleCSV(t *testing.T, path string) ([]byte, [][]string) {
	t.Helper()
	contents, err := os.ReadFile(path)
	require.NoError(t, err)
	rows, err := csv.NewReader(strings.NewReader(string(contents))).ReadAll()
	require.NoError(t, err)
	return contents, rows
}

func queryExportLifecyclePlan(t *testing.T, query func() (*sql.Rows, error)) []string {
	t.Helper()
	rows, err := query()
	require.NoError(t, err)
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	require.Len(t, columns, 1, "inner SELECT columns must not leak into the EXPLAIN response")
	var lines []string
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		lines = append(lines, line)
	}
	require.NoError(t, rows.Err())
	return lines
}

// Public SQL control for successful content, destination failure and session reuse.
// Cancellation phase synchronization is covered in frontend's real statement tests.
func TestExportLifecyclePublicSQL(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(2)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		name := strings.ToLower(testutils.GetDatabaseName(t))
		mustExec(t, ctx, conn, fmt.Sprintf("create database `%s`", name))
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanupCancel()
			_, err := db.ExecContext(cleanupCtx, fmt.Sprintf("drop database if exists `%s`", name))
			require.NoError(t, err)
		}()
		mustExec(t, ctx, conn, fmt.Sprintf("use `%s`", name))
		mustExec(t, ctx, conn, "create table t(id int primary key, note varchar(16))")
		mustExec(t, ctx, conn, "insert into t values (1,'a'),(2,'b')")
		path := filepath.Join(t.TempDir(), "dump.csv")
		mustExec(t, ctx, conn, fmt.Sprintf("select id,note from t order by id into outfile '%s' fields terminated by ',' enclosed by '' lines terminated by '\\n' header 'false'", path))
		file, err := os.Open(path)
		require.NoError(t, err)
		defer file.Close()
		rows, err := csv.NewReader(file).ReadAll()
		require.NoError(t, err)
		require.Equal(t, [][]string{{"1", "a"}, {"2", "b"}}, rows)
		// A regular file used as a parent gives a deterministic destination
		// failure without relying on permissions, disk capacity or timing.
		blockedParent := filepath.Join(t.TempDir(), "regular-file")
		require.NoError(t, os.WriteFile(blockedParent, []byte("occupied"), 0600))
		badPath := filepath.Join(blockedParent, "dump.csv")
		for range 2 {
			_, err = conn.ExecContext(ctx, fmt.Sprintf("select id,note from t into outfile '%s' header 'false'", badPath))
			require.ErrorContains(t, err, "not a directory")
		}
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from t").Scan(&count))
		require.Equal(t, 2, count)

		mustExec(t, ctx, conn, "create table explain_base(id int primary key, note varchar(16))")
		mustExec(t, ctx, conn, "insert into explain_base values (1,'a'),(2,'b'),(3,'c')")
		for round := 0; round < 2; round++ {
			roundDir := t.TempDir()
			plainPath := filepath.Join(roundDir, "plain.csv")
			directPath := filepath.Join(roundDir, "direct.csv")
			analyzePath := filepath.Join(roundDir, "analyze.csv")
			textPreparePath := filepath.Join(roundDir, "text-prepare.csv")
			binaryPreparePath := filepath.Join(roundDir, "binary-prepare.csv")
			analyzeSQL := func(path string) string {
				return fmt.Sprintf("explain analyze select id,note into outfile '%s' from explain_base where id<=3 order by id", path)
			}

			plainLines := queryExportLifecyclePlan(t, func() (*sql.Rows, error) {
				return conn.QueryContext(ctx, fmt.Sprintf("explain select id,note into outfile '%s' from explain_base where id<=3 order by id", plainPath))
			})
			require.NotEmpty(t, plainLines)
			require.NoFileExists(t, plainPath)

			mustExec(t, ctx, conn, fmt.Sprintf("select id,note into outfile '%s' from explain_base where id<=3 order by id", directPath))
			wantBytes, wantRows := readExportLifecycleCSV(t, directPath)
			require.Equal(t, [][]string{{"id", "note"}, {"1", "a"}, {"2", "b"}, {"3", "c"}}, wantRows)
			checkAnalyze := func(lines []string, path string) {
				require.NotEmpty(t, lines)
				require.Contains(t, strings.Join(lines, "\n"), "outputRows=3")
				for _, line := range lines {
					for _, innerValue := range []string{"1", "2", "3", "a", "b", "c"} {
						require.NotEqual(t, innerValue, line, "inner SELECT row leaked into EXPLAIN response")
					}
				}
				gotBytes, gotRows := readExportLifecycleCSV(t, path)
				require.Equal(t, wantBytes, gotBytes)
				require.Equal(t, wantRows, gotRows)
			}
			checkAnalyze(queryExportLifecyclePlan(t, func() (*sql.Rows, error) {
				return conn.QueryContext(ctx, analyzeSQL(analyzePath))
			}), analyzePath)

			prepareName := fmt.Sprintf("explain_outfile_%d", round)
			prepareSQL := strings.ReplaceAll(analyzeSQL(textPreparePath), "'", "''")
			mustExec(t, ctx, conn, fmt.Sprintf("prepare %s from '%s'", prepareName, prepareSQL))
			func() {
				defer func() {
					cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cleanupCancel()
					_, err := conn.ExecContext(cleanupCtx, "deallocate prepare "+prepareName)
					require.NoError(t, err)
				}()
				checkAnalyze(queryExportLifecyclePlan(t, func() (*sql.Rows, error) {
					return conn.QueryContext(ctx, "execute "+prepareName)
				}), textPreparePath)
			}()

			func() {
				stmt, err := conn.PrepareContext(ctx, analyzeSQL(binaryPreparePath))
				require.NoError(t, err)
				defer stmt.Close()
				checkAnalyze(queryExportLifecyclePlan(t, func() (*sql.Rows, error) {
					return stmt.QueryContext(ctx)
				}), binaryPreparePath)
			}()

			var note string
			require.NoError(t, conn.QueryRowContext(ctx, "select note from explain_base where id=3").Scan(&note))
			require.Equal(t, "c", note)
		}
	})
}
