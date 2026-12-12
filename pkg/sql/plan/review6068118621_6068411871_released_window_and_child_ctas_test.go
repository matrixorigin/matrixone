// Copyright 2021 MatrixOrigin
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

package plan

import (
	"context"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

// Reviews 6068118621/6068411871, finding 1: a marker-free released view whose
// body keeps nested parenthesized time windows infers like the released
// CREATE boundary - the immediate parenthesized child owns the effective
// window, and the deeper peeled window is neither adopted nor rejected as a
// duplicate; a marked current-generation definition keeps the whole-statement
// validation instead.
func TestReleasedMarkerFreeNestedWindowInferenceBindsMiddleOwner(t *testing.T) {
	createSQL := "create view pg189.v_triple as ((select count(*) as a from pg189.tw_src interval(ts, 1, minute)) interval(ts, 2, minute) order by a) interval(ts, 3, minute) limit 5"
	def := `{"Stmt":"` + createSQL + `","DefaultDatabase":"pg189","sql_mode":"","security_type":"DEFINER"}`
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	ctx.SetContext(context.Background())
	seedReleasePg189TwSrc(t, ctx)
	viewDef := &TableDef{
		Name: "v_triple", DbName: "pg189", DbId: 7, TblId: 4022, LogicalId: 4022, Version: 5,
		TableType: catalog.SystemViewRel,
		ViewSql:   &pbplan.ViewDef{View: def},
		Cols:      []*ColDef{{Name: "stale", Typ: pbplan.Type{Id: int32(types.T_int8)}}},
	}
	q := mockQualifiedTableName("pg189", "v_triple")
	ctx.tablesByQualifiedName[q] = viewDef
	ctx.objectsByQualifiedName[q] = &ObjectRef{DbName: "pg189", ObjName: "v_triple", Obj: 4022, SchemaName: "pg189"}
	ctx.SetContext(WithRestoredViewDefinition(context.Background(), "pg189", "v_triple", def, createSQL))
	var data ViewData
	require.NoError(t, json.Unmarshal([]byte(def), &data))
	stmt, perr := mysql.ParseOne(context.Background(), data.Stmt, 1)
	require.NoErrorf(t, perr, "the reviewers' triple-window CTAS body must parse")
	cv, okCv := stmt.(*tree.CreateView)
	require.Truef(t, okCv, "the persisted statement is the CREATE VIEW")
	inner := restoredLegacyInnerWindowInferenceInput(ctx, "pg189", "v_triple", cv.AsSource)
	require.Samef(t, cv.AsSource.Select.(*tree.ParenSelect).Select, inner,
		"the inference input is the immediate parenthesized child, matching the released boundary")
	// Semantic ownership beyond pointer identity: the selected inference
	// input's OWN time window is the released two-minute middle ownership,
	// not the peeled inner one-minute or the outer three-minute wrapper.
	require.NotNilf(t, inner.TimeWindow, "the selected inference input carries the immediate middle time window")
	windowCtx := tree.NewFmtCtx(dialect.MYSQL)
	inner.TimeWindow.Format(windowCtx)
	require.Equalf(t, "interval(ts, 2, minute)", strings.ToLower(windowCtx.String()),
		"the immediate middle SELECT owns the two-minute window in the actual inference boundary")
	cols, derr := DescribeViewColumns(ctx, def)
	require.NoErrorf(t, derr, "the marker-free describe must bind like the released CREATE inference")
	require.Lenf(t, cols, 1, "one visible output column")
	require.Equal(t, "a", cols[0].Name)
	regen, rerr := RegenerateViewDefinition(ctx, def)
	require.NoErrorf(t, rerr, "the marker-free regeneration succeeds without the duplicate-window rejection")
	require.NotNilf(t, regen, "the regenerated definition is real")
	// A marked current-generation definition on the same shape keeps the
	// complete-statement validation surface.
	marked := markedReleaseViewData(t, def)
	requireRecognizedMarker(t, marked)
	markedCtx := NewMockCompilerContext(false, newPlanTestProcess(t))
	markedCtx.SetContext(context.Background())
	_, mderr := DescribeViewColumns(markedCtx, marked)
	require.ErrorContainsf(t, mderr, "multiple time window clauses",
		"a marked definition keeps the whole-statement duplicate-window validation")
}

func TestCTASPageInferencePreservesSource(t *testing.T) {
	ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
	ctx.SetContext(context.Background())
	seedReleasePg189TwSrc(t, ctx)
	for _, query := range []string{
		"(select 7 as a limit 1) limit 1",
		"((select 7 as a limit 5) limit 3)",
		"((select 7 as a) limit 3)",
		"(select 7 as a limit (5) offset (0)) limit 3 offset 0+0",
		"(select 7 as a limit 5 offset 1) limit 3 offset 1",
		"with w as (select 99 as a) (select a from w) limit 1",
	} {
		stmt, err := mysql.ParseOne(ctx.GetContext(), "create table pg189.dst as "+query, 1)
		require.NoError(t, err)
		source := stmt.(*tree.CreateTable).AsSource
		before := tree.String(source, dialect.MYSQL)
		for _, prepared := range []bool{false, true} {
			private, pages := DeepCopyCTASSource(source)
			cols, _, _, err := genAsSelectCols(ctx, ctx.GetContext(), private, pages, prepared, nil)
			require.NoErrorf(t, err, "%s, prepared=%v", query, prepared)
			require.Len(t, cols, 1)
			require.Equal(t, "a", cols[0].Name)
			require.Equal(t, before, tree.String(source, dialect.MYSQL))
		}
	}
}
