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

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/stretchr/testify/require"
)

// Review 6095032855 (P1): an unprojected ORDER BY column authored inside a
// pagination stage must keep its authored local binding - the WITH scope it
// lexically belongs to - instead of falling through the synthesized page
// wrapper to an enclosing query. Each variant runs on its own bounded,
// isolated connection; the one-winner contracts encode the exact rows.
const r6095WithAB = "with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b)"

func TestReview6095AuthoredPaginationSortBindingWitness(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rootCtx, rootCancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rootCancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		setupDB, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer setupDB.Close()
		_, err = setupDB.ExecContext(rootCtx, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		// Bounded, error-surfacing cleanup is registered the moment the
		// database exists, before any table setup can fail its way out;
		// setup uses the pooled handle and every variant below keeps its
		// own isolated connection.
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		_, err = setupDB.ExecContext(rootCtx, "create table if not exists r6095_sort_db.smq (v int)")
		require.NoError(t, err)
		_, err = setupDB.ExecContext(rootCtx, "insert into r6095_sort_db.smq values (-1)")
		require.NoError(t, err)
		_, err = setupDB.ExecContext(rootCtx, "create table if not exists r6095_sort_db.k147x (v int)")
		require.NoError(t, err)
		_, err = setupDB.ExecContext(rootCtx, "insert into r6095_sort_db.k147x values (-1)")
		require.NoError(t, err)
		_, err = setupDB.ExecContext(rootCtx, "create table if not exists r6095_sort_db.lq (w int)")
		require.NoError(t, err)
		_, err = setupDB.ExecContext(rootCtx, "insert into r6095_sort_db.lq values (0)")
		require.NoError(t, err)

		paged := func(stmt string) string { return "select " + stmt + " from (select 0 as b) o" }
		probe := func(t *testing.T, name, stmt string, want []int) {
			t.Helper()
			pdb, pdbErr := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/r6095_sort_db?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, pdbErr)
			defer pdb.Close()
			pconn, pconnErr := pdb.Conn(rootCtx)
			require.NoError(t, pconnErr)
			defer pconn.Close()
			pctx, pcancel := context.WithTimeout(rootCtx, 20*time.Second)
			defer pcancel()
			rowsQ, qerr := pconn.QueryContext(pctx, stmt)
			require.NoErrorf(t, qerr, "%s must resolve and execute cleanly (x.b must bind the authored WITH scope): %s", name, stmt)
			got := []int{}
			defer rowsQ.Close()
			for rowsQ.Next() {
				var v int
				require.NoError(t, rowsQ.Scan(&v))
				got = append(got, v)
			}
			require.NoErrorf(t, rowsQ.Err(), "%s must complete its result stream cleanly", name)
			require.Equalf(t, want, got, "%s must return exactly %v in order", name, want)
		}

		t.Run("page_sort_witness_local_b", func(t *testing.T) {
			// The reviewer's exact single-winner witness: local x.b orders
			// the page (b asc: 1 -> a=2 first), the final page keeps 2.
			probe(t, "page sort witness", paged("(("+r6095WithAB+" (select a from x) order by b limit 2) limit 1)"), []int{2})
		})
		t.Run("no_enclosing_local_b", func(t *testing.T) {
			// Without any enclosing b the page must still sort by authored
			// x.b, not fail with 1054 by looking outward for a missing name.
			probe(t, "no enclosing b", "select (("+r6095WithAB+" (select a from x) order by b limit 2) limit 1)", []int{2})
		})
		t.Run("single_page_control", func(t *testing.T) {
			// Without the final restrict page both locally-ordered rows
			// survive: [2, 1]. Runs as a derived-table subject so the two-row
			// page is a legal query result rather than a scalar-arity error.
			probe(t, "single page control", "select a from ((("+r6095WithAB+" (select a from x) order by b limit 2))) d", []int{2, 1})
		})
		t.Run("inner_order_by_control", func(t *testing.T) {
			// The inner-ORDER-BY spelling keeps its owned binding today.
			probe(t, "inner order by control", paged("(("+r6095WithAB+" (select a from x order by b limit 2)) limit 1)"), []int{2})
		})
		t.Run("projected_column_control", func(t *testing.T) {
			// A visible page projection of b binds within the page itself.
			// The page projects two columns, so it runs as a derived-table
			// subject rather than a scalar expression.
			probe(t, "projected column control", "select a from ((("+r6095WithAB+" (select a, b from x) order by b limit 2) limit 1)) d", []int{2})
		})
		t.Run("true_outer_case_zero_binding", func(t *testing.T) {
			// No local b exists: the ORDER BY's b must resolve the true outer
			// binding, and the outer value must determine exactly one
			// deterministic winner: case b=0 orders by a ascending -> [1].
			probe(t, "true outer b=0", "select ((with x as (select 1 as a union all select 2 as a) (select a from x) order by (case when b = 0 then a else -a end) limit 2) limit 1) from (select 0 as b) o", []int{1})
		})
		t.Run("true_outer_case_three_binding", func(t *testing.T) {
			// The same shape with a different outer value: case b!=0 orders
			// by -a, so [2] wins. Both deterministic winners can only come
			// from a genuine outer binding.
			probe(t, "true outer b=3", "select ((with x as (select 1 as a union all select 2 as a) (select a from x) order by (case when b = 0 then a else -a end) limit 2) limit 1) from (select 3 as b) o", []int{2})
		})
		t.Run("nested_with_shadowed_inner_wins", func(t *testing.T) {
			// A same-name enclosing CTE must not capture a nested paged
			// WITH-owning region whose page was adopted natively: the inner
			// declaration stays attached to its authored region and the
			// inner rows (b asc -> a=2 first) win through the outer page.
			probe(t, "nested shadowed derived", "select a from ((with x as (select 9 as a, 5 as b) (("+r6095WithAB+" (select a from x) order by b limit 2)) limit 1)) d", []int{2})
		})
		t.Run("nested_with_shadowed_scalar", func(t *testing.T) {
			probe(t, "nested shadowed scalar", "select ((with x as (select 9 as a, 5 as b) (("+r6095WithAB+" (select a from x) order by b limit 2)) limit 1)) from (select 0 as z) o", []int{2})
		})
		t.Run("nested_with_third_spelling", func(t *testing.T) {
			probe(t, "nested third spelling", "select a from ((with x as (select 9 as a, 5 as b) (("+r6095WithAB+" (select a from x) order by b limit 2))) limit 1) d2", []int{2})
		})
		t.Run("nested_with_isolated_keeps_inner", func(t *testing.T) {
			// The outer CTE is differently named: losing the inner
			// declaration errors on the missing relation instead.
			probe(t, "nested isolated inner-only", "select a from ((with ox as (select 9 as a, 5 as b) (("+r6095WithAB+" (select a from x) order by b limit 2)) limit 1)) d", []int{2})
		})
		t.Run("two_stage_multipage_legal", func(t *testing.T) {
			// A second page ordering the first page's projected column keeps
			// the ordinary multipage composition: inner [2,1] (local b asc),
			// then outer order-by-a limit 1 -> [1].
			probe(t, "two stage multipage", "select a from ((("+r6095WithAB+" (select a from x) order by b limit 2)) order by a limit 1) d3", []int{1})
		})
		t.Run("inner_with_subject_witness_enclosing_zero", func(t *testing.T) {
			// Reviews 6096924595/6096934987: the pagination subject owns an
			// inner WITH (y) while the local sort name b belongs to x. The
			// trailing y-declaration must not block the composed page: b
			// binds x.b regardless of an enclosing same-spelling b.
			probe(t, "inner WITH witness o.b=0", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with y as (select 0 as z) select a from x) order by (case when b = 0 then a else -a end) limit 2) limit 1) from (select 0 as b) o", []int{2})
		})
		t.Run("inner_with_subject_witness_enclosing_three", func(t *testing.T) {
			probe(t, "inner WITH witness o.b=3", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with y as (select 0 as z) select a from x) order by (case when b = 0 then a else -a end) limit 2) limit 1) from (select 3 as b) o", []int{2})
		})
		t.Run("inner_with_subject_witness_no_enclosing", func(t *testing.T) {
			// Without any enclosing b the same composition must still sort
			// by authored x.b, not fail with an unknown-column error.
			probe(t, "inner WITH witness no outer", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with y as (select 0 as z) select a from x) order by (case when b = 0 then a else -a end) limit 2) limit 1)", []int{2})
		})
		t.Run("trailing_order_after_own_limit", func(t *testing.T) {
			// Inline 4726363541: a clause-bearing WITH subject (its own LIMIT)
			// followed by an enclosing ORDER BY b must keep the authored
			// binding and expose exactly one result column a: [2, 1].
			probe(t, "trailing order after own limit", "(with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) select a from x limit 2) order by b", []int{2, 1})
		})
		t.Run("qualified_outer_correlation_zero", func(t *testing.T) {
			// A genuinely qualified outer reference (o.b) must keep binding
			// the enclosing scope even though an authored local b also
			// exists: the winner flips with the outer value alone.
			probe(t, "qualified outer correlation b=0", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (select a from x) order by (case when o.b = 0 then a else -a end) limit 2) limit 1) from (select 0 as b) o", []int{1})
		})
		t.Run("qualified_outer_correlation_three", func(t *testing.T) {
			probe(t, "qualified outer correlation b=3", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (select a from x) order by (case when o.b = 0 then a else -a end) limit 2) limit 1) from (select 3 as b) o", []int{2})
		})
		t.Run("enclosing_limit_only_homonym_containment", func(t *testing.T) {
			// A REAL same-name shadowing discriminator with deterministic
			// output: the outer query and the region both declare x. The
			// region orders its own rows by its local b (5 then 3), and the
			// pure enclosing LIMIT stage keeps exactly one - [5] proves the
			// region's FROM binds the INNER declaration (the outer same-name
			// row would be 99). The plan-level fallback containment itself
			// (hostEnclosingWith before the wrap) is discriminated by
			// TestEnclosingAuthoredPagesComposeAtTheWithTerminal and
			// TestEnclosingStagesStayOutsideTheWithRegion; this public SQL
			// control pins the compatible row contract on the same route.
			probe(t, "pure enclosing limit same-name", "select a from ((with x as (select 99 as a, 1 as b) ((with x as (select 3 as a, 2 as b union all select 5 as a, 1 as b) (select a from x) order by b)) limit 1)) d", []int{5})
		})
		t.Run("enclosing_nonadopted_order_limit_keeps_scope_outside", func(t *testing.T) {
			// A non-adopted enclosing ORDER+LIMIT stage must not acquire the
			// region's CTE scope: referencing the with-declared relation by
			// qualified name there stays outside its FROM contract and yields
			// the established typed error (20301 missing FROM-clause entry),
			// in the published and corrected behavior alike.
			stmt := "select a from ((with ox as (select 99 as a, 1 as b) ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (select a from x) order by b limit 2)) order by ox.b limit 1)) d"
			_, err := mysql.ParseOne(context.Background(), stmt, 1)
			require.NoError(t, err, "the statement must parse; the contract discrimination lives in binding")
			pdb, pdbErr := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/r6095_sort_db?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, pdbErr)
			defer pdb.Close()
			pconn, pconnErr := pdb.Conn(rootCtx)
			require.NoError(t, pconnErr)
			defer pconn.Close()
			pctx, pcancel := context.WithTimeout(rootCtx, 20*time.Second)
			defer pcancel()
			_, qerr := pconn.ExecContext(pctx, stmt)
			require.Error(t, qerr, "the qualified enclosing sort must stay outside the region's WITH-WITHOUT-FROM contract: the failure is the contract, not an accident")
			require.ErrorContains(t, qerr, "20301", "the rejection must keep the established MySQL error number for the missing FROM-clause entry")
			require.ErrorContains(t, qerr, "missing FROM-clause entry", "the rejection must keep the established typed message; the full published and corrected text is: Error 20301 (HY000): invalid input: missing FROM-clause entry for table 'ox'")
		})
		t.Run("mixed_order_with_innocuous_scalar_composes", func(t *testing.T) {
			// An innocuous scalar sharing the unprojected local sort key
			// must compose: no FROM operand names a region declaration, so
			// b keeps its authored x.b binding, sort-then-LIMIT order is
			// preserved, and a stays the sole projected column.
			probe(t, "mixed b + scalar", "(with x as (select 1 as a,2 as b union all select 2 as a,1 as b) select a from x limit 2) order by b + (select 0)", []int{2, 1})
		})
		t.Run("mixed_order_list_with_innocuous_scalar_composes", func(t *testing.T) {
			probe(t, "mixed list b, scalar", "(with x as (select 1 as a,2 as b union all select 2 as a,1 as b) select a from x limit 2) order by b, (select 0)", []int{2, 1})
		})
		t.Run("mixed_flat_reference_semantics_control", func(t *testing.T) {
			probe(t, "flat mixed control", "with x as (select 1 as a,2 as b union all select 2 as a,1 as b) select a from x order by b + (select 0) limit 2", []int{2, 1})
		})
		t.Run("schema_qualified_same_basename_scalar_composes", func(t *testing.T) {
			// The visible CTE and the database-qualified physical table are
			// BOTH named smq: the binder consults the CTE scope only for an
			// unqualified reference, so the qualified physical keeps its
			// authored owner below the composed page while the unprojected
			// local sort name keeps its composed smq.b binding - exactly
			// [2,1] with a the sole projected heading.
			pdb, pdbErr := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/r6095_sort_db?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, pdbErr)
			defer pdb.Close()
			pconn, pconnErr := pdb.Conn(rootCtx)
			require.NoError(t, pconnErr)
			defer pconn.Close()
			pctx, pcancel := context.WithTimeout(rootCtx, 20*time.Second)
			defer pcancel()
			rowsQ, qerr := pconn.QueryContext(pctx, "(with smq as (select 1 as a,2 as b union all select 2 as a,1 as b) select a from smq limit 2) order by b + (select max(v) from r6095_sort_db.smq)")
			require.NoErrorf(t, qerr, "the qualified same-basename scalar must resolve and execute cleanly: %v", qerr)
			cols, cerr := rowsQ.Columns()
			require.NoErrorf(t, cerr, "headings must be readable")
			require.Lenf(t, cols, 1, "exactly one heading; got %v", cols)
			require.Equalf(t, "a", cols[0], "the sole heading; got %v", cols)
			got := []int{}
			defer rowsQ.Close()
			for rowsQ.Next() {
				var v int
				require.NoError(t, rowsQ.Scan(&v))
				got = append(got, v)
			}
			require.NoErrorf(t, rowsQ.Err(), "the stream must complete cleanly")
			require.Equalf(t, []int{2, 1}, got, "exactly [2 1] in order; got %v", got)
		})
		t.Run("right_hand_join_homonym_declines_to_physical_owner", func(t *testing.T) {
			// UNQUALIFIED k147x on the right of the cross join: the
			// collision confined to the right-hand JOIN operand is found
			// through both operands, so the stage keeps its authored outer
			// page and the scalar keeps the physical k147x(v).
			probe(t, "right-hand join homonym", "(with k147x as (select 1 as a union all select 2 as a) (select a from k147x limit 5)) order by a * (select max(v) from lq cross join k147x)", []int{2, 1})
		})
		t.Run("nested_derived_homonym_declines_to_physical_owner", func(t *testing.T) {
			// The derived FROM body is traversed through its paren wrapper:
			// its UNQUALIFIED homonym reference is captureable, so the
			// stage stays on the authored outer page.
			probe(t, "nested derived homonym", "(with k147x as (select 1 as a union all select 2 as a) (select a from k147x limit 5)) order by a * (select max(v) from (select v from k147x) d2)", []int{2, 1})
		})
		t.Run("scalar_local_with_shadow_still_composes", func(t *testing.T) {
			// A lexically closer WITH declaration shields the name for the
			// subquery's own references, so composition is an equivalence
			// and the subquery keeps its local binding either way.
			probe(t, "local shadow compose", "(with k147x as (select 1 as a union all select 2 as a) (select a from k147x limit 5)) order by a * (select q from (with k147x as (select 3 as q) select q from k147x) d3)", []int{1, 2})
		})
		t.Run("union_set_operand_declines_to_physical_owner", func(t *testing.T) {
			// glm253: a set-union operand parses as a bare SelectClause, so
			// the FROM descent accepts it directly and the operand's
			// unqualified physical homonym is traversal-visible: the stage
			// keeps its authored outer page and the scalar keeps the
			// physical k147x(v).
			probe(t, "union set operand", "(with k147x as (select 1 as a union all select 2 as a) (select a from k147x limit 5)) order by a * (select max(v) from (select v from k147x union all select -1) u)", []int{2, 1})
		})
		t.Run("nested_scalar_inherits_enclosing_with_composes", func(t *testing.T) {
			// glm254: an expression-owned inner subquery inherits its
			// enclosing scalar's WITH, so the nested k147x reference is
			// lexically shielded and not capturable by the region
			// declaration: composition is the equivalence, b keeps its
			// authored owner, and a stays the sole projection. The deeper
			// no-shadow twin keeps declining through the ci homonym
			// family, preserving its authored physical owner.
			probe(t, "nested scalar local with", "(with k147x as (select 1 as a,2 as b union all select 2 as a,1 as b) select a from k147x limit 2) order by b + (with k147x as (select 0 as v) select (select max(v) from k147x))", []int{2, 1})
		})
		t.Run("three_level_projection_keeps_middle_with_shields", func(t *testing.T) {
			// glm255: a middle SELECT level's WITH is owned by that level
			// alone - the reflection never re-enters a scanned block with
			// the grandparent's scope - so the innermost projection
			// subquery keeps the middle declaration and b remains bound
			// to the authored region subject with a as the sole column.
			probe(t, "three-level projection", "(with k147x as (select 1 as a,2 as b union all select 2 as a,1 as b) select a from k147x limit 2) order by b + (select (with k147x as (select 0 as v) select (select max(v) from k147x)))", []int{2, 1})
		})
		t.Run("predicate_subquery_from_declines_to_physical_owner", func(t *testing.T) {
			// glm255: a scalar predicate on the direct own-limit subject
			// reads the physical homonym through the authored outer page
			// (the composed spelling would capture the region CTE); the
			// schema-qualified twin composes because its reference is
			// never capturable.
			probe(t, "direct-subject predicate", "(with k147x as (select 1 as a union all select 2 as a) select a from k147x limit 2) order by a * (select -1 from (select 0 as w) dw where (select max(v) from k147x) = -1)", []int{2, 1})
		})
		t.Run("union_operand_projection_declines_to_physical_owner", func(t *testing.T) {
			// glm255: a collision confined to a bare UNION operand's
			// SELECT expression is captured by the same common traversal
			// the wrapped path uses, keeping the scalar's physical owner.
			probe(t, "union-operand projection", "(with k147x as (select 1 as a union all select 2 as a) select a from k147x limit 2) order by a * (select max(kx) from (select (select max(v) from k147x) as kx from (select 0 as w) dw union all select -2) u)", []int{2, 1})
		})
		t.Run("join_on_subquery_declines_to_physical_owner", func(t *testing.T) {
			// glm256: bindJoin binds and flattens scalar subqueries in the
			// INNER JOIN ON condition, so a same-name FROM hidden there is
			// captureable: the stage keeps its authored outer page and the
			// ON scalar keeps the physical k147x(v). The schema-qualified
			// twin composes because its reference is never capturable.
			probe(t, "join-on cond subquery", "(with k147x as (select 1 as a union all select 2 as a) select a from k147x limit 2) order by a * (select -1 from (select 0 as w) l inner join (select 0 as z) r on (select max(v) from k147x) = -1)", []int{2, 1})
		})
		t.Run("inner_order_by_scalar_declines_to_physical_owner", func(t *testing.T) {
			// glm256: the wrapper select's own ORDER BY reaches the order
			// binder in its scope, so a collision only inside that inner
			// ORDER BY key keeps the authored physical owner: the inner
			// two-row sort resolves max(v) from the physical and picks
			// its authored row, giving the outer [1 2].
			probe(t, "inner order-by scalar", "(with k147x as (select 1 as a union all select 2 as a) select a from k147x limit 2) order by a * (select x from (select 1 as x union all select -1 as x) tx order by x * (select max(v) from k147x) limit 1)", []int{1, 2})
		})
		t.Run("group_by_subquery_declines_to_physical_owner", func(t *testing.T) {
			// glm256: the GROUP BY position reaches the binder too (its
			// standalone spelling is native SQL); the group-by scalar
			// keeps the authored physical owner through the outer page.
			probe(t, "group-by subquery", "(with k147x as (select 1 as a union all select 2 as a) select a from k147x limit 2) order by a * (select -1 from (select 0 as w) dw group by (select max(v) from k147x))", []int{2, 1})
		})
		t.Run("named_window_order_declines_to_physical_owner", func(t *testing.T) {
			// glm257: mergeWindowValidationDependencies binds even unused
			// named window declarations, and the window ORDER BY space
			// binds through the ordinary expression binder in the owning
			// clause's scope - the scalar keeps its authored physical
			// owner; the flat spelling keeps its captured 1054 baseline.
			probe(t, "named window order", "(with k147x as (select 1 as a union all select 2 as a) select a from k147x limit 2) order by a * (select -1 s from (select 0 as w, 1 as z) dw window wnd as (order by (select max(v) from k147x)))", []int{2, 1})
		})
		t.Run("named_window_used_and_partition_decline_to_physical_owner", func(t *testing.T) {
			// glm257: the used-window spelling (sum over wnd) and the
			// PARTITION BY space take the same decision; the direct
			// set-wrapped ORDER BY spelling stays behind its native
			// executor rejection (20102), with the derived-table
			// neighbor covering the supported route.
			probe(t, "used window partition", "(with k147x as (select 1 as a union all select 2 as a) select a from k147x limit 2) order by a * (select -1 s from (select 0 as w, 1 as z) dw window wnd as (partition by (select max(v) from k147x)))", []int{2, 1})
		})
		t.Run("clause_free_terminal_adoption_keeps_authored_scalar_scope", func(t *testing.T) {
			// glm262 (review 6099799740): a clause-free subject whose paren
			// chain declares its own WITH must not adopt the enclosing
			// ORDER/LIMIT at that terminal when the sort expression's
			// subquery could be captured by the nested declaration: the
			// authored scalar keeps its physical owner (MAX(v) = -1, so the
			// ascending page picks a = 2 first), never the inner CTE's 1.
			// The schema-qualified twin and the no-nested-WITH control keep
			// their authored results untouched.
			probe(t, "review 6099799740 nested-with terminal", "select ((with x as (select 1 as a union all select 2 as a) (with k147x as (select 1 as v) select a from x) order by a * (select max(v) from k147x) limit 2) limit 1)", []int{2})
			probe(t, "review 6099799740 nested-with terminal qualified", "select ((with x as (select 1 as a union all select 2 as a) (with k147x as (select 1 as v) select a from x) order by a * (select max(v) from r6095_sort_db.k147x) limit 2) limit 1)", []int{2})
			probe(t, "review 6099799740 no nested with control", "select ((with x as (select 1 as a union all select 2 as a) (select a from x) order by a * (select max(v) from k147x) limit 2) limit 1)", []int{2})
		})
		t.Run("two_depth_terminal_adoption_covers_crossed_with_holders", func(t *testing.T) {
			// glm263 (review 6099799740 follow-up): the terminal-adoption
			// destination crosses EVERY ParenSelect level, so a declaration
			// hidden below an unrelated intermediate WITH is a capture
			// candidate exactly like a first-level one: the authored scalar
			// keeps the physical k147x (v = -1) and the page picks a = 2,
			// never the deeper CTE's 1. The qualified twin and the plain
			// one-depth review shape stay untouched.
			probe(t, "review 6099799740 two-depth crossed with", "select ((with x as (select 1 as a union all select 2 as a) (with y as (select 0 as z) (with k147x as (select 1 as v) select a from x)) order by a * (select max(v) from k147x) limit 2) limit 1)", []int{2})
			probe(t, "review 6099799740 two-depth crossed with qualified", "select ((with x as (select 1 as a union all select 2 as a) (with y as (select 0 as z) (with k147x as (select 1 as v) select a from x)) order by a * (select max(v) from r6095_sort_db.k147x) limit 2) limit 1)", []int{2})
		})
		t.Run("declaration_body_orders_keep_native_capture_semantics", func(t *testing.T) {
			// glm253: the earlier CTE body's unqualified homonym resolves to
			// the local WITH's own k147x declaration at EVERY lexical
			// level - the standalone control (no pagination anywhere, in
			// the glm253 receipts) fails with the same typed 1054 - so both
			// declaration orders preserve the binder's native output
			// whether the stage composes or wraps.
			pdbD, derr := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/r6095_sort_db?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
			require.NoError(t, derr)
			defer pdbD.Close()
			pconnD, pcerr := pdbD.Conn(rootCtx)
			require.NoError(t, pcerr)
			defer pconnD.Close()
			for _, stmt := range []string{
				"(with k147x as (select 1 as a union all select 2 as a) (select a from k147x limit 5)) order by a * (select max(v) from (with q as (select v from k147x), k147x as (select 66 as z) select max(v) from q) dq)",
				"(with k147x as (select 1 as a union all select 2 as a) (select a from k147x limit 5)) order by a * (select max(v) from (with k147x as (select 66 as z), q as (select v from k147x) select max(v) from q) dq)",
			} {
				pctxD, pcancelD := context.WithTimeout(rootCtx, 20*time.Second)
				rowsD, dqr := pconnD.QueryContext(pctxD, stmt)
				if rowsD != nil {
					defer func() { _ = rowsD.Close() }()
				}
				require.ErrorContainsf(t, dqr, "column v does not exist", "the native declaration-body semantics keep the local WITH's own binding at every level: %s", stmt)
				if rowsD != nil {
					require.NoErrorf(t, rowsD.Err(), "the failed-capture rows must drain and close cleanly: %s", stmt)
				}
				pcancelD()
			}
		})
	})
}

// Review 6095032855 (P3): real engine validation of the two extended
// reference positions. A bare-END datetime column drives the time-window
// INTERVAL owner through an actual bucketed aggregate, and the CREATE
// INDEX INCLUDE spelling is exercised at the engine boundary, retaining
// the exact observed parser/engine split rather than asserting an
// unsupported combination.
func TestReview6095IntervalIncludeEngineWitness(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rootCtx, rootCancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rootCancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		setupDB, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer setupDB.Close()
		_, err = setupDB.ExecContext(rootCtx, "create database if not exists r6095_endref_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_endref_db")
		execOn := func(stmt string) error {
			pdb, pdbErr := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/r6095_endref_db?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
			if pdbErr != nil {
				return pdbErr
			}
			defer pdb.Close()
			pconn, pconnErr := pdb.Conn(rootCtx)
			if pconnErr != nil {
				return pconnErr
			}
			defer pconn.Close()
			pctx, pcancel := context.WithTimeout(rootCtx, 20*time.Second)
			defer pcancel()
			_, execErr := pconn.ExecContext(pctx, stmt)
			return execErr
		}
		require.NoError(t, execOn("create table ev (end datetime, id int, v int)"))
		require.NoError(t, execOn("insert into ev values ('2026-01-01 00:00:00', 1, 10), ('2026-01-01 00:00:30', 1, 20)"))
		// The time-window owner interval(end, 1, minute) buckets both rows
		// into the same minute window for their common id.
		pdb, pdbErr := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/r6095_endref_db?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, pdbErr)
		defer pdb.Close()
		pconn, pconnErr := pdb.Conn(rootCtx)
		require.NoError(t, pconnErr)
		defer pconn.Close()
		pctx, pcancel := context.WithTimeout(rootCtx, 20*time.Second)
		defer pcancel()
		rowsQ, qerr := pconn.QueryContext(pctx, "select count(*) from ev group by id interval(end, 1, minute)")
		require.NoErrorf(t, qerr, "the bare-END interval owner must execute on the real engine")
		defer func() { require.NoError(t, rowsQ.Close()) }()
		require.Truef(t, rowsQ.Next(), "the single minute window must aggregate")
		var got int
		require.NoError(t, rowsQ.Scan(&got))
		require.Equal(t, 2, got, "both rows fall into the same one-minute window")
		require.False(t, rowsQ.Next())
		require.NoError(t, rowsQ.Err())
		// The supported native DDL must succeed outright: this
		// implementation's index INCLUDE accepts the admitted bare-END
		// column-reference position end to end.
		require.NoErrorf(t, execOn("create index ci_e on ev (id) include (end)"),
			"the bare-END include DDL must succeed on this implementation")
	})
}
