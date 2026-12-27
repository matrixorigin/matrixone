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

package sqlintegration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

type explainFormatJSONPlan struct {
	QueryBlock explainFormatJSONQueryBlock `json:"query_block"`
	MatrixOne  explainFormatJSONMatrixOne  `json:"matrixone"`
}

type explainFormatJSONQueryBlock struct {
	SelectID   int                           `json:"select_id"`
	Table      *explainFormatJSONTable       `json:"table"`
	NestedLoop []explainFormatJSONNestedLoop `json:"nested_loop"`
}

type explainFormatJSONNestedLoop struct {
	Table *explainFormatJSONTable `json:"table"`
}

type explainFormatJSONTable struct {
	TableName         string   `json:"table_name"`
	AccessType        string   `json:"access_type"`
	PossibleKeys      []string `json:"possible_keys"`
	Key               string   `json:"key"`
	AttachedCondition string   `json:"attached_condition"`
}

type explainFormatJSONMatrixOne struct {
	SchemaVersion int                     `json:"schema_version"`
	StatementType string                  `json:"statement_type"`
	Steps         []explainFormatJSONStep `json:"steps"`
	Nodes         []explainFormatJSONNode `json:"nodes"`
}

type explainFormatJSONStep struct {
	Step int    `json:"step"`
	Root string `json:"root"`
}

type explainFormatJSONNode struct {
	ID          string   `json:"id"`
	Operator    string   `json:"operator"`
	TableName   string   `json:"table_name"`
	JoinType    string   `json:"join_type"`
	Expressions []string `json:"expressions"`
}

func extractBVTRegexForStatement(t *testing.T, sqlFixturePath, targetStmt string) string {
	t.Helper()
	raw, err := os.ReadFile(sqlFixturePath)
	require.NoError(t, err)

	lines := strings.Split(string(raw), "\n")
	for i, line := range lines {
		if strings.TrimSpace(line) != targetStmt {
			continue
		}
		require.Greater(t, i, 0, "target SQL statement must be preceded by a @regex directive")
		directive := strings.TrimSpace(lines[i-1])
		const (
			prefix = `-- @regex("`
			suffix = `",true)`
		)
		require.True(t, strings.HasPrefix(directive, prefix), "unexpected directive prefix: %s", directive)
		require.True(t, strings.HasSuffix(directive, suffix), "unexpected directive suffix: %s", directive)
		return strings.TrimSuffix(strings.TrimPrefix(directive, prefix), suffix)
	}
	require.Failf(t, "missing target SQL statement in BVT fixture", "statement %q not found in %s", targetStmt, sqlFixturePath)
	return ""
}

func TestExplainFormatJSONPublicPath(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()

		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const schema = "explain_format_json_34337"
		exec := func(tb testing.TB, stmt string) {
			tb.Helper()
			_, execErr := conn.ExecContext(ctx, stmt)
			require.NoError(tb, execErr, stmt)
		}
		explainJSON := func(tb testing.TB, stmt string) (string, explainFormatJSONPlan) {
			tb.Helper()
			rows, queryErr := conn.QueryContext(ctx, stmt)
			require.NoError(tb, queryErr, stmt)
			defer rows.Close()

			var docs []string
			for rows.Next() {
				var doc string
				require.NoError(tb, rows.Scan(&doc))
				docs = append(docs, doc)
			}
			require.NoError(tb, rows.Err())
			require.Len(tb, docs, 1, "EXPLAIN FORMAT=JSON must return a single JSON row")

			var decoded explainFormatJSONPlan
			require.NoError(tb, json.Unmarshal([]byte(docs[0]), &decoded), docs[0])
			return docs[0], decoded
		}

		exec(t, "drop database if exists "+schema)
		exec(t, "create database "+schema)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		exec(t, "use "+schema)

		exec(t, "create table t(id int primary key, email varchar(64), name varchar(64), unique key uq_email (email))")
		exec(t, "insert into t values (1, 'a@x', 'alice'), (2, 'b@x', 'bob')")
		exec(t, "create table orders(id int primary key, user_id int, amount int)")
		exec(t, "insert into orders values (10, 1, 100), (20, 2, 200)")

		t.Run("forced_unique_index_34337", func(t *testing.T) {
			const query = "explain format=json select id, name from t force index (uq_email) where email = 'a@x'"
			rawJSON, decoded := explainJSON(t, query)
			t.Logf("EXPLAIN_FORMAT_JSON_34337=%s", rawJSON)

			require.Equal(t, 1, decoded.QueryBlock.SelectID)
			require.NotNil(t, decoded.QueryBlock.Table, rawJSON)
			require.Empty(t, decoded.QueryBlock.NestedLoop, rawJSON)
			require.Equal(t, "t", decoded.QueryBlock.Table.TableName, rawJSON)
			require.Equal(t, "uq_email", decoded.QueryBlock.Table.Key, rawJSON)
			require.Contains(t, decoded.QueryBlock.Table.PossibleKeys, "uq_email", rawJSON)
			require.NotEmpty(t, decoded.QueryBlock.Table.AccessType, rawJSON)
			require.NotContains(t, rawJSON, "__mo_index_unique_", rawJSON)
			require.NotEmpty(t, decoded.MatrixOne.Nodes, rawJSON)

			pattern := extractBVTRegexForStatement(
				t,
				"../../../test/distributed/cases/optimizer/explain_format_json.sql",
				query+";",
			)
			re, compileErr := regexp.Compile(pattern)
			require.NoError(t, compileErr, pattern)
			require.True(t, re.MatchString(rawJSON), "BVT regex must match real EXPLAIN FORMAT=JSON output: %s", rawJSON)

			negativeSamples := []struct {
				name string
				doc  string
			}{
				{
					name: "select_id_only_with_table_and_key_in_matrixone",
					doc:  `{"query_block":{"select_id":1},"matrixone":{"schema_version":1,"nodes":[{"id":"1","operator":"Index Table Scan","table_name":"t","key":"uq_email"}]}}`,
				},
				{
					name: "select_id_only_with_nested_table_object_in_matrixone",
					doc:  `{"query_block":{"select_id":1},"matrixone":{"schema_version":1,"table":{"table_name":"t","key":"uq_email"}}}`,
				},
				{
					name: "query_block_table_missing_key_while_matrixone_has_uq_email",
					doc:  `{"query_block":{"select_id":1,"table":{"table_name":"t","access_type":"ALL"}},"matrixone":{"schema_version":1,"nodes":[{"id":"1","table_name":"t.uq_email","key":"uq_email"}]}}`,
				},
				{
					name: "query_block_table_uses_qualified_index_name",
					doc:  `{"query_block":{"select_id":1,"table":{"table_name":"t.uq_email","key":"uq_email"}},"matrixone":{"schema_version":1,"nodes":[]}}`,
				},
				{
					name: "query_block_table_has_possible_keys_without_chosen_key",
					doc:  `{"query_block":{"select_id":1,"table":{"table_name":"t","possible_keys":["uq_email"]}},"matrixone":{"schema_version":1,"nodes":[]}}`,
				},
			}
			for _, sample := range negativeSamples {
				require.False(t, re.MatchString(sample.doc), "BVT regex must reject %s: %s", sample.name, sample.doc)
			}
		})

		t.Run("plain_left_join", func(t *testing.T) {
			rawJSON, decoded := explainJSON(t,
				"explain format=json select u.id, o.amount from t u left join orders o on u.id = o.user_id")
			require.Equal(t, 1, decoded.QueryBlock.SelectID)
			require.Nil(t, decoded.QueryBlock.Table, rawJSON)
			require.Len(t, decoded.QueryBlock.NestedLoop, 2, rawJSON)

			aliases := make([]string, 0, len(decoded.QueryBlock.NestedLoop))
			for _, elem := range decoded.QueryBlock.NestedLoop {
				require.NotNil(t, elem.Table, rawJSON)
				aliases = append(aliases, elem.Table.TableName)
			}
			require.Equal(t, []string{"u", "o"}, aliases, rawJSON)
			require.NotEmpty(t, decoded.MatrixOne.Nodes, rawJSON)
		})

		t.Run("mixed_left_join_union_all", func(t *testing.T) {
			rawJSON, decoded := explainJSON(t,
				"explain format=json select u.id, o.amount from t u left join orders o on u.id = o.user_id union all select m.id, m.id from t m")
			require.Equal(t, 1, decoded.QueryBlock.SelectID)
			require.Nil(t, decoded.QueryBlock.Table, rawJSON)
			require.Empty(t, decoded.QueryBlock.NestedLoop, rawJSON)
			require.NotEmpty(t, decoded.MatrixOne.Nodes, rawJSON)
		})

		t.Run("recursive_cte_union_all_join", func(t *testing.T) {
			rawJSON, decoded := explainJSON(t,
				"explain format=json with recursive r(id, depth) as ("+
					"select id, 0 from t "+
					"union all "+
					"select o.id, r.depth + 1 from r join t a on r.id = a.id join orders o on o.user_id = a.id where r.depth < 3"+
					") select id, depth from r")
			require.Equal(t, 1, decoded.QueryBlock.SelectID)
			require.Nil(t, decoded.QueryBlock.Table, rawJSON)
			require.Empty(t, decoded.QueryBlock.NestedLoop, rawJSON)
			require.NotEmpty(t, decoded.MatrixOne.Nodes, rawJSON)

			var foundRecursiveAll bool
			for _, node := range decoded.MatrixOne.Nodes {
				if slices.Contains(node.Expressions, "recursive_union_mode=ALL") {
					foundRecursiveAll = true
					break
				}
			}
			require.True(t, foundRecursiveAll, "expected matrixone.nodes to preserve recursive_union_mode=ALL: %s", rawJSON)
		})
	})
}
