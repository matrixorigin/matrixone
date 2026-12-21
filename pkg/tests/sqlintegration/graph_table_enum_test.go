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
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// A predicate or COLUMNS item with a subquery is evaluated over per-match
// slots that the branches project. An ENUM slot must behave like the base
// table's column: its label where it is shown, its stored ordinal in numeric
// uses, also inside the subquery. The labels are digits that differ from the
// ordinals, so reading the label gives other rows.
func TestGraphTableEnumInSubqueries(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		const database = "pgq_enum_subqueries"
		db, conn := openGraphDatabase(t, ctx, cn, database)
		defer func() {
			_ = conn.Close()
			cleanupSQLIntegration(t, cn, "drop database if exists "+database)
			_ = db.Close()
		}()
		graphExec(t, ctx, conn,
			// Ordinals: id 1 -> 1, ids 2 and 3 -> 2, id 21 -> 2. Bitmaps: id 1 -> 2, id 2 -> 3.
			"create table colors (id bigint primary key, shade enum('2','1'), tags set('b','a'))",
			"insert into colors values (1, '2', 'a'), (2, '1', 'b,a'), (3, '1', null)",
			"create table more (id bigint primary key, shade enum('2','1'), tags set('b','a'))",
			"insert into more values (21, '1', 'b')",
			"create table hues (id bigint primary key, src bigint, dst bigint)",
			"insert into hues values (1, 1, 2), (2, 2, 1), (3, 2, 3)",
			"create table tints (id bigint primary key, src bigint, dst bigint)",
			"insert into tints values (1, 1, 21)")
		// bright has one vertex table; wide adds a second one under the same
		// label, so a match has several branches and the slots cross a UNION ALL.
		defer registerGraph(t, ctx, conn, `create property graph bright
			vertex tables (colors as colors key (id) label node properties (id, shade, tags))
			edge tables (hues as hues key (id) source key (src) references colors (id)
				destination key (dst) references colors (id) label link no properties)`)()
		defer registerGraph(t, ctx, conn, `create property graph wide
			vertex tables (colors as colors key (id) label node properties (id, shade, tags),
				more as more key (id) label node properties (id, shade, tags))
			edge tables (hues as hues key (id) source key (src) references colors (id)
				destination key (dst) references colors (id) label link no properties,
				tints as tints key (id) source key (src) references colors (id)
				destination key (dst) references more (id) label link no properties)`)()

		const hop = "from colors a join hues h on h.src = a.id join colors b on b.id = h.dst"
		graph := func(name, match, columns string) string {
			return "select * from graph_table(" + name + " match " + match + " columns (" + columns + "))"
		}
		runGraphOracleCases(t, ctx, conn, []graphOracleCase{
			{"a CAST in an EXISTS predicate reads the ordinal",
				graph("bright", "(a where exists (select 1 where cast(a.shade as unsigned) = 1))-[is link]->{1,1}(b)", "a.id as a, b.id as b"),
				"select a.id, b.id " + hop + " where cast(a.shade as unsigned) = 1",
				nil, []string{"1|2"}},
			{"a CAST beside an EXISTS conjunct reads the ordinal",
				graph("bright", "(a where cast(a.shade as unsigned) = 1 and exists (select 1))-[is link]->{1,1}(b)", "a.id as a, b.id as b"),
				"select a.id, b.id " + hop + " where cast(a.shade as unsigned) = 1",
				nil, []string{"1|2"}},
			{"a comparison with a number in an EXISTS predicate reads the ordinal",
				graph("bright", "(a where exists (select 1 where a.shade = 2))-[is link]->{1,1}(b)", "a.id as a, b.id as b"),
				"select a.id, b.id " + hop + " where a.shade = 2",
				nil, []string{"2|1", "2|3"}},
			{"COLUMNS subqueries read the ordinal and show the label",
				graph("bright", "(a)-[is link]->{1,1}(b)", "a.id as a, b.id as b, (select cast(a.shade as unsigned)) as o, "+
					"(select a.shade + 0) as p, (select a.shade) as l, a.shade as s, cast(a.shade as unsigned) as d"),
				"select a.id, b.id, cast(a.shade as unsigned), a.shade + 0, a.shade, a.shade, cast(a.shade as unsigned) " + hop,
				nil, []string{"1|2|1|1|2|2|1", "2|1|2|2|1|1|2", "2|3|2|2|1|1|2"}},
			{"two COLUMNS subqueries with MATCHNUM read both ordinals",
				graph("bright", "(a)-[is link]->{1,1}(b)", "a.id as a, (select cast(a.shade as unsigned)) + (select cast(b.shade as unsigned)) as s, b.shade as l, matchnum() > 0 as m"),
				"select a.id, cast(a.shade as unsigned) + cast(b.shade as unsigned), b.shade, true " + hop,
				nil, []string{"1|3|1|1", "2|3|2|1", "2|4|1|1"}},
			{"ANY SHORTEST reads the ordinal in a predicate and in COLUMNS",
				graph("bright", "p = any shortest (a where exists (select 1 where cast(a.shade as unsigned) = 1))-[is link]->+(b)",
					"a.id as a, b.id as b, (select cast(b.shade as unsigned)) as o, b.shade as l, path_length(p) as n"),
				"select a.id, b.id, cast(b.shade as unsigned), b.shade, 1 " + hop + " where a.id = 1 union all " +
					"select 1, b.id, cast(b.shade as unsigned), b.shade, 2 from colors b where b.id in (1, 3)",
				nil, []string{"1|2|2|1|1", "1|1|1|2|2", "1|3|2|1|2"}},
			{"ANY SHORTEST reads the ordinal in a destination predicate",
				graph("bright", "any shortest (a)-[is link]->+(b where exists (select 1 where b.shade + 0 = 1))", "a.id as a, b.id as b, (select b.shade + 0) as o"),
				"select a.id, b.id, b.shade + 0 from colors a, colors b where a.id in (1, 2) and b.shade + 0 = 1",
				nil, []string{"1|1|1", "2|1|1"}},
			{"slots of two vertex tables cross a UNION ALL and keep the ENUM",
				graph("wide", "(a)-[is link]->(b where exists (select 1 where cast(b.shade as unsigned) = 2))",
					"a.id as a, b.id as b, b.shade as l, (select b.shade + 0) as o, cast(b.shade as unsigned) as d"),
				"select a.id, b.id, b.shade, b.shade + 0, cast(b.shade as unsigned) " + hop + " where cast(b.shade as unsigned) = 2 union all " +
					"select a.id, b.id, b.shade, b.shade + 0, cast(b.shade as unsigned) from colors a join tints h on h.src = a.id join more b on b.id = h.dst",
				nil, []string{"1|2|1|2|2", "2|3|1|2|2", "1|21|1|2|2"}},
			{"ordering and grouping the output of ENUM slots follow the ordinal",
				"select l, count(*) from graph_table(wide match (a)-[is link]->(b) columns (b.shade as l, (select 1) as o)) g group by l order by l limit 1",
				"select shade, count(*) from colors where id = 1",
				nil, []string{"2|1"}},
			{"a SET slot keeps its label",
				graph("wide", "(a)-[is link]->(b)", "b.id as b, (select b.tags) as t, b.tags as u, (select 1) as o"),
				"select b.id, b.tags, b.tags, 1 from colors b where b.id in (1, 2, 3) union all select id, tags, tags, 1 from more",
				nil, []string{"1|a|a|1", "2|b,a|b,a|1", "3|NULL|NULL|1", "21|b|b|1"}},
		})

		// These shapes have known base-table bugs (#35439, #35440, #31900).
		// A graph property must give exactly what its base-table column gives,
		// rows or error, so the graph follows when the base table is fixed.
		for _, tc := range []struct{ name, graph, base string }{
			{"a string function inside a numeric CAST (#35439)",
				graph("bright", "(a)", "a.id as a, cast(concat(a.shade, '0') as unsigned) as n, (select 1) as o"),
				"select id, cast(concat(shade, '0') as unsigned), 1 from colors"},
			{"a correlated scalar subquery with a filter returns the ENUM (#35440)",
				graph("bright", "(a)", "a.id as a, (select a.shade where false) as v"),
				"select a.id, (select a.shade where false) from colors a"},
			{"ENUM division (#31900)",
				graph("bright", "(a)", "a.id as a, (select a.shade / 1) as v"),
				"select a.id, (select a.shade / 1) from colors a"},
		} {
			graphRows, graphErr := tryGraphRows(ctx, conn, tc.graph)
			baseRows, baseErr := tryGraphRows(ctx, conn, tc.base)
			if baseErr != nil {
				require.Error(t, graphErr, tc.name)
				require.Equal(t, baseErr.Error(), graphErr.Error(), tc.name)
				continue
			}
			require.NoError(t, graphErr, tc.name)
			require.ElementsMatch(t, baseRows, graphRows, tc.name)
		}

		// A property is declared with one type in a graph: a table altered
		// afterwards makes the graph invalid, so no slot mixes ENUM types.
		graphExec(t, ctx, conn, "alter table more modify shade enum('1','2')")
		_, err = conn.ExecContext(ctx, graph("wide", "(a)-[is link]->(b)", "b.shade as l, (select 1) as o"))
		require.ErrorContains(t, err, "inconsistent declared types")
	})
}

// tryGraphRows returns the rows of a query as graphRows renders them, or its
// error.
func tryGraphRows(ctx context.Context, conn *sql.Conn, query string) ([]string, error) {
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	values := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range values {
		ptrs[i] = &values[i]
	}
	out := []string{}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		fields := make([]string, len(values))
		for i, v := range values {
			fields[i] = "NULL"
			if v.Valid {
				fields[i] = v.String
			}
		}
		out = append(out, strings.Join(fields, "|"))
	}
	return out, rows.Err()
}
