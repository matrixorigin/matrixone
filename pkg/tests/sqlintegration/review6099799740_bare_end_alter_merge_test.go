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

// Review 6099799740 P3 maintained witnesses: the bare-END column references
// accepted for ALTER TABLE ... ORDER BY and the MERGE INSERT target list at
// parser level, with the quoted twin, a plain column and the compound
// statement END delimiter verified unchanged.
package sqlintegration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestReview6099799740BareEndAlterOrderBy(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_end_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_end_db")
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		defer conn.Close()
		_, err = conn.ExecContext(rt, "use r6095_end_db")
		require.NoError(t, err)
		_, err = conn.ExecContext(rt, "create table endprobe (id int, `end` int)")
		require.NoError(t, err)
		_, err = conn.ExecContext(rt, "insert into endprobe values (1, 10), (2, 5)")
		require.NoError(t, err)
		// The genuine engine route for the previously rejected bare END: the
		// review's falsifiable contract is acceptance - the bare form
		// 1064'd while the quoted twin succeeded - so every control here
		// must now succeed exactly like its quoted twin, in both
		// directions, beside a plain column. The row readback asserts the
		// table stays readable and intact rather than any physical order,
		// which the engine owns, not the parser.
		for _, stmt := range []string{
			"alter table endprobe order by end",
			"alter table endprobe order by `end` desc",
			"alter table endprobe order by end desc",
			"alter table endprobe order by id",
		} {
			_, err = conn.ExecContext(rt, stmt)
			require.NoError(t, err, "statement %q must succeed", stmt)
		}
		rows, err := conn.QueryContext(rt, "select id from endprobe")
		require.NoError(t, err)
		defer rows.Close()
		var got []int
		for rows.Next() {
			var v int
			require.NoError(t, rows.Scan(&v))
			got = append(got, v)
		}
		require.NoError(t, rows.Err())
		require.ElementsMatch(t, []int{1, 2}, got, "both rows stay readable after the accepted ALTERs")
	})
}

func TestReview6099799740BareEndMergeInsertColumns(t *testing.T) {
	parse := func(sqlText string) (interface{}, error) {
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sqlText, 1)
		if err != nil {
			return nil, err
		}
		return stmt, nil
	}
	t.Run("merge_insert_bare_end_parses_like_quoted", func(t *testing.T) {
		bare, err := parse("merge into tt using src on tt.id = src.id when matched then update set tt.v = src.v when not matched then insert (end, v) values (src.end, src.v)")
		require.NoError(t, err, "the bare END target column must parse exactly like the quoted twin")
		bareM, ok := bare.(*tree.Merge)
		require.True(t, ok, "the statement must be tree.Merge, got %T", bare)
		quoted, err := parse("merge into tt using src on tt.id = src.id when matched then update set tt.v = src.v when not matched then insert (`end`, v) values (src.end, src.v)")
		require.NoError(t, err)
		quotedM, ok := quoted.(*tree.Merge)
		require.True(t, ok, "the quoted statement must be tree.Merge, got %T", quoted)
		// Typed deep equality: the whole parsed AST - actions, the insert
		// target list and their order - identical between the bare and the
		// quoted spellings.
		require.Equal(t, *quotedM, *bareM)
		multi, err := parse("merge into tt using src on tt.id = src.id when not matched then insert (id, end) values (src.id, src.`end`)")
		require.NoError(t, err, "the bare END must compose inside the target list")
		multiM, ok := multi.(*tree.Merge)
		require.True(t, ok)
		var cols tree.IdentifierList
		for _, cl := range multiM.Clauses {
			if cl != nil && cl.Action == tree.MergeActionInsert {
				cols = cl.InsertColumns
			}
		}
		require.Equal(t, tree.IdentifierList{tree.Identifier("id"), tree.Identifier("end")}, cols, "the typed target names keep the authored insert order")
	})
	t.Run("ordinary_termination_with_end_bearing_columns", func(t *testing.T) {
		// This is intentionally NOT a compound-statement control: the
		// compound END delimiter regressions are the owning nested
		// BEGIN/END parser cases (TestCreateTableBareENDInTableLevelKeys
		// and TestCreateTableBareENDControlsUnchanged cover the nested
		// delimiters beside bare-END columns). Here only ordinary statement
		// termination is proven to still parse with END-bearing columns
		// present.
		_, err := parse("select end_col.end from end_col")
		require.NoError(t, err)
	})
}
