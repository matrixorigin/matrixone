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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestViewCheckOptionCanonicalization(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		setupCtx, cancelSetup := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancelSetup()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		const schema = "view_check_option_canonicalization"
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		execSQLRequire(t, setupCtx, db, "drop database if exists "+schema)
		cancelSetup()
		for round := 0; round < 2; round++ {
			t.Run(fmt.Sprintf("round_%d", round+1), func(t *testing.T) {
				// Each replay/recreation round owns its complete execution and
				// teardown budget; the preceding round must not consume it.
				ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
				defer cancel()
				execSQLRequire(t, ctx, db, "create database "+schema)
				execSQLRequire(t, ctx, db, "create view "+schema+".current_v as select 1 with cAsCaDeD check option")
				var current string
				require.NoError(t, db.QueryRowContext(ctx,
					"select mo_view_check_option(viewdef) from mo_catalog.mo_tables where reldatabase=? and relname='current_v' and account_id=0", schema).Scan(&current))
				require.Equal(t, "CASCADED", current)

				if !testing.Short() || round == 0 {
					// Exercise the public scalar used by VIEWS without rewriting
					// catalog rows, changing admission floors, or waiting for the
					// startup predecessor VIEWS definition to be reconciled.
					for _, tc := range []struct {
						persisted string
						want      string
					}{
						{`{"Stmt":"create view old as select 1 with local check option"}`, "LOCAL"},
						{`{"Stmt":"create view old as select 1 with cascaded check option"}`, current},
						{`{"Stmt":"create view old as select 1 with CaScAdEd check option"}`, current},
						{`{"Stmt":"CREATE VIEW old AS SELECT 1 WITH CASCADED CHECK OPTION"}`, current},
						{`{"Stmt":"create view old as select 1"}`, "NONE"},
					} {
						var option, definition string
						require.NoError(t, db.QueryRowContext(ctx,
							"select mo_view_check_option(?), mo_view_definition(?)", tc.persisted, tc.persisted).Scan(&option, &definition))
						require.Equal(t, tc.want, option, tc.persisted)
						require.Equal(t, "select 1", definition)
					}
					// Replaying a legacy definition must preserve explicit COLLATE.
					// Binary and case-insensitive comparisons distinguish lost syntax.
					for _, tc := range []struct {
						collation string
						want      int
					}{{"utf8mb4_bin", 0}, {"utf8mb4_unicode_ci", 1}} {
						persisted := fmt.Sprintf(`{"Stmt":"create view old as select 'A' collate %s = 'a' as eq"}`, tc.collation)
						var definition string
						require.NoError(t, db.QueryRowContext(ctx, "select mo_view_definition(?)", persisted).Scan(&definition))
						require.Contains(t, definition, "collate "+tc.collation)
						var equal int
						require.NoError(t, db.QueryRowContext(ctx, definition).Scan(&equal))
						require.Equal(t, tc.want, equal, definition)
					}
					// A metadata round trip retains NAME_CONST's public column name,
					// bytes, column type, character set and collation for new and Stmt-only rows.
					type replayCase struct {
						selectSQL, want string
						recreate        bool
					}
					replayCases := make([]replayCase, 0, 25)
					replayCases = append(replayCases, []replayCase{
						{selectSQL: `select 'ab' as c`, want: "ab", recreate: true},
						{selectSQL: `select 'a\\b' as c`, want: "a\\b"},
						{selectSQL: `select 'é\\界' as c`, want: "é\\界"},
						{selectSQL: `select src.ab as c from (select _binary 'ab') src`, want: "ab"},
						{selectSQL: `select src.ab as c from (select _binary 'ab' as ab) src`, want: "ab", recreate: true},
						{selectSQL: `select src.` + "`n + 1`" + ` as c from (select n + 1 from (select 1 as n) t) src`, want: "2"},
						{selectSQL: `select src.` + "`a\\b`" + ` as c from (select name_const('a\\b', 1)) src`, want: "1"},
						{selectSQL: `select src.ab as c from (select _binary 'ab') src(ab)`, want: "ab"},
						{selectSQL: `with src as (select _binary 'ab') select ab as c from src`, want: "ab"},
						{selectSQL: `select src.ab as c from ((select _binary 'ab') union all (select _binary 'cd' where false)) src`, want: "ab"},
						{selectSQL: `select (select src.ab from (select _binary 'ab') src) as c`, want: "ab"},
						{selectSQL: `select name_const('c', 1)`, want: "1", recreate: true},
						{selectSQL: `select name_const('c', 'plain') as c`, want: "plain"},
						{selectSQL: `select name_const('c', _binary 'a\\b') as c`, want: "a\\b"},
						{selectSQL: `select length(name_const('c', 'a\\b')) as c`, want: "3"},
						{selectSQL: `select name_const('c', 'a\\b') as c`, want: "a\\b"},
						{selectSQL: `select name_const('c', ('a\\b'))`, want: "a\\b"},
						{selectSQL: `select name_const('c', 'a\\b' collate utf8mb4_bin)`, want: "a\\b"},
						{selectSQL: `select c from (select name_const('c', 'a\\b')) src`, want: "a\\b"},
						{selectSQL: `select name_const('c', 'a\\b$''é') as c`, want: "a\\b$'é"},
					}...)
					// The accepted literal domain crosses the declared VARCHAR limit.
					// Include both sides of that boundary and a multi-byte value whose
					// byte count crosses it while its character count does not.
					for _, width := range []int{65534, 65535, 65536} {
						value := strings.Repeat("a", width-1) + `\`
						replayCases = append(replayCases, replayCase{
							selectSQL: "select '" + strings.ReplaceAll(value, `\`, `\\`) + "' as c",
							want:      value,
							recreate:  width == 65535,
						})
					}
					for index, value := range []string{strings.Repeat("界", 32768) + `\`, strings.Repeat("界", 65535) + `\`} {
						replayCases = append(replayCases, replayCase{
							selectSQL: "select name_const('c', '" + strings.ReplaceAll(value, `\`, `\\`) + "') as c",
							want:      value,
							recreate:  index == 1,
						})
					}
					metadataNames := make([][3]string, 0, len(replayCases))
					for index, tc := range replayCases {
						// Keep the original index so recreation uses the same source
						// and replay names with the same expression after teardown.
						if round == 1 && !tc.recreate {
							continue
						}
						names := [3]string{fmt.Sprintf("name_const_source_%d", index)}
						source := fmt.Sprintf("%s.name_const_source_%d", schema, index)
						execSQLRequire(t, ctx, db, "create view "+source+" as "+tc.selectSQL)
						read := func(view string) [3]string {
							t.Helper()
							valueRows, err := db.QueryContext(ctx, "select *, charset(c), collation(c) from "+view)
							require.NoError(t, err)
							defer valueRows.Close()
							valueNames, err := valueRows.Columns()
							require.NoError(t, err)
							require.Len(t, valueNames, 3)
							require.Equal(t, "c", valueNames[0])
							require.True(t, valueRows.Next(), "view %s: %v", view, valueRows.Err())
							var values [3]string
							require.NoError(t, valueRows.Scan(&values[0], &values[1], &values[2]))
							require.False(t, valueRows.Next(), "view must return exactly one row: %s", view)
							require.NoError(t, valueRows.Err())
							// Keep the independent empty-result metadata path. The data
							// result above also checks its actual wire column shape.
							rows, err := db.QueryContext(ctx, "select * from "+view+" limit 0")
							require.NoError(t, err)
							defer rows.Close()
							names, err := rows.Columns()
							require.NoError(t, err)
							require.Equal(t, []string{"c"}, names)
							require.False(t, rows.Next())
							require.NoError(t, rows.Err())
							return values
						}
						want := read(source)
						require.Equal(t, tc.want, want[0])
						var currentDefinition string
						require.NoError(t, db.QueryRowContext(ctx,
							"select mo_view_definition(viewdef) from mo_catalog.mo_tables where account_id=0 and reldatabase=? and relname=?",
							schema, fmt.Sprintf("name_const_source_%d", index)).Scan(&currentDefinition))
						persisted, err := json.Marshal(map[string]string{"Stmt": "create view old as " + tc.selectSQL})
						require.NoError(t, err)
						var legacyDefinition string
						// A SQL literal keeps this input's actual width; an untyped
						// prepared parameter can acquire a default VARCHAR bound.
						legacyInput := strings.ReplaceAll(strings.ReplaceAll(string(persisted), `\`, `\\`), "'", "''")
						require.NoError(t, db.QueryRowContext(ctx, "select mo_view_definition('"+legacyInput+"')").Scan(&legacyDefinition))
						for generation, definition := range []string{currentDefinition, legacyDefinition} {
							names[generation+1] = fmt.Sprintf("name_const_replayed_%d_%d", index, generation)
							replayed := schema + "." + names[generation+1]
							execSQLRequire(t, ctx, db, "create view "+replayed+" as "+definition)
							require.Equal(t, want, read(replayed), definition)
						}
						metadataNames = append(metadataNames, names)
					}
					if round == 1 {
						require.Len(t, metadataNames, 5)
					}
					// The column catalog is stable after CREATE. Read it once for
					// the round instead of repeating an information_schema scan for
					// every source and replay; retain the same per-view type oracle.
					columnTypes := func() map[string]string {
						rows, err := db.QueryContext(ctx,
							"select table_name, column_type from information_schema.columns where table_schema=? and column_name='c'", schema)
						require.NoError(t, err)
						defer rows.Close()
						result := make(map[string]string, len(metadataNames)*3)
						for rows.Next() {
							var name, columnType string
							require.NoError(t, rows.Scan(&name, &columnType))
							require.NotContains(t, result, name)
							require.NotEmpty(t, columnType)
							result[name] = columnType
						}
						require.NoError(t, rows.Err())
						return result
					}()
					require.Len(t, columnTypes, len(metadataNames)*3)
					for _, names := range metadataNames {
						for _, name := range names {
							require.Contains(t, columnTypes, name)
							require.Equal(t, columnTypes[names[0]], columnTypes[name], name)
						}
					}
				} else {
					// Keep one inexpensive source/replay pair in the second short
					// round so same-CN teardown and name reuse remain covered.
					const sourceName = "name_const_source_0"
					const replayName = "name_const_replayed_0_1"
					execSQLRequire(t, ctx, db, "create view "+schema+"."+sourceName+" as select 'ab' as c")
					var definition string
					require.NoError(t, db.QueryRowContext(ctx,
						"select mo_view_definition(viewdef) from mo_catalog.mo_tables where account_id=0 and reldatabase=? and relname=?",
						schema, sourceName).Scan(&definition))
					execSQLRequire(t, ctx, db, "create view "+schema+"."+replayName+" as "+definition)
					columnTypes := make(map[string]string, 2)
					for _, name := range []string{sourceName, replayName} {
						var value, columnType string
						require.NoError(t, db.QueryRowContext(ctx, "select c from "+schema+"."+name).Scan(&value))
						require.Equal(t, "ab", value, name)
						require.NoError(t, db.QueryRowContext(ctx,
							"select column_type from information_schema.columns where table_schema=? and table_name=? and column_name='c'",
							schema, name).Scan(&columnType))
						require.NotEmpty(t, columnType, name)
						columnTypes[name] = columnType
					}
					require.Equal(t, columnTypes[sourceName], columnTypes[replayName])
				}
				execSQLRequire(t, ctx, db, "drop database "+schema)
				var remaining int
				require.NoError(t, db.QueryRowContext(ctx,
					"select count(*) from mo_catalog.mo_tables where reldatabase=? and account_id=0", schema).Scan(&remaining))
				require.Zero(t, remaining, "verify teardown before reusing the same CN")
			})
			if t.Failed() {
				return
			}
		}
	})
}
