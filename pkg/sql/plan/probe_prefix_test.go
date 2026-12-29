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

package plan

import (
	"os"
	"strings"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func prefixGuardPlan(t *testing.T, prefix, mode string) *planpb.Query {
	t.Helper()
	proc := testutil.NewPlanProcess(t)
	mock, cache := NewMockCompilerContext(true, proc), NewStatsCache()
	for name, rows := range map[string]float64{"lineitem": 600037902, "part": 20000000} {
		table := mock.tables[name]
		stats := NewStatsInfo()
		stats.TableName, stats.TableCnt = name, rows
		stats.AccurateObjectNumber, stats.BlockNumber = 1, int64(rows/8192)+1
		for _, col := range table.Cols {
			ndv := rows
			if col.Name == "l_partkey" {
				ndv = 20e6
			}
			if col.Name == "p_type" {
				ndv = 150
				col.Typ.Charset = uint32(types.CharsetUTF8)
				col.Typ.NotNullable = false
			}
			stats.NdvMap[col.Name] = ndv
			stats.MinValMap[col.Name], stats.MaxValMap[col.Name] = 1, ndv
			if col.Name == "l_shipdate" {
				stats.NdvMap[col.Name] = 2526
				stats.MinValMap[col.Name] = float64(types.DateFromCalendar(1992, 1, 2))
				stats.MaxValMap[col.Name] = float64(types.DateFromCalendar(1998, 12, 1))
			}
			stats.DataTypeMap[col.Name] = uint64(col.Typ.Id)
			stats.SizeMap[col.Name] = uint64(rows) * 16
		}
		cache.Set(table.TblId, stats)
	}
	ctx := &fixedStatsCompilerContext{&statsCacheCompilerContext{MockCompilerContext: mock, statsCache: cache}}
	sql, err := os.ReadFile("tpch/q14.sql")
	require.NoError(t, err)
	stmt := mustParseStmt(t, proc.Ctx, strings.Replace(string(sql), "PROMO%", prefix, 1))
	defer stmt.Free()
	optimizer := NewBaseOptimizer(ctx)
	if mode == "deferred" {
		optimizer = NewPrepareOptimizer(ctx)
	}
	query, err := optimizer.Optimize(stmt, mode == "prepare", nil)
	require.NoError(t, err)
	return query
}

func TestOptimizeProbePrefix(t *testing.T) {
	q := prefixGuardPlan(t, "SaLe%", "direct")
	wire, err := q.Marshal()
	require.NoError(t, err)
	restored := new(planpb.Query)
	require.NoError(t, restored.Unmarshal(wire))
	require.True(t, proto.Equal(q, restored))
	require.Len(t, ValidLocalRuntimeFilterDomains(restored), 1)
	domain := restored.LocalRuntimeFilterDomains[0]
	join := restored.Nodes[domain.SourceScanNodeId]
	scan := restored.Nodes[domain.Targets[0].ScanNodeId]
	agg := restored.Nodes[planParents(restored)[join.NodeId]]
	require.True(t, probePrefixShuffle(join))
	require.False(t, joinBuildDomainProbe(scan, join, false))
	require.True(t, joinBuildDomainProbe(scan, join, true))
	require.True(t, totalProbePrefix(scan.ProjectList[1]), "scan projection %v", scan.ProjectList)
	guard := scan.ProjectList[1]
	require.Equal(t, "SaLe%", guard.GetF().Args[1].GetLit().GetSval())
	require.Equal(t, int32(1), guard.GetF().Args[0].GetCol().ColPos)
	require.Equal(t, int32(1), join.ProjectList[0].GetCol().ColPos)
	require.Equal(t, guard.Typ, join.ProjectList[0].Typ)
	condition := agg.AggList[0].GetF().Args[0].GetF().Args[0]
	require.Equal(t, &planpb.ColRef{}, condition.GetCol())
	require.Equal(t, guard.Typ, condition.Typ)
	require.Equal(t, int32(types.T_decimal256), agg.AggList[0].Typ.Id)

	for _, tc := range []struct {
		pattern, mode string
	}{{"SaLe%", "prepare"}, {"SaLe%", "deferred"}, {"Sa_e%", "direct"}} {
		t.Run(tc.mode, func(t *testing.T) {
			q := prefixGuardPlan(t, tc.pattern, tc.mode)
			for _, node := range q.Nodes {
				if node.NodeType == planpb.Node_TABLE_SCAN && node.TableDef.Name == "part" {
					require.NotNil(t, node.ProjectList[1].GetCol())
					return
				}
			}
			t.Fatal("missing probe scan")
		})
	}
}

// Start from the actual unoptimized aggregate. Only the pattern changes from
// a wildcard to a literal prefix of the same width.
func probePrefixCandidate(t *testing.T) *planpb.Query {
	t.Helper()
	q := prefixGuardPlan(t, "Sa_e%", "direct")
	require.Len(t, ValidLocalRuntimeFilterDomains(q), 1)
	agg := q.Nodes[planParents(q)[q.LocalRuntimeFilterDomains[0].SourceScanNodeId]]
	guard := agg.AggList[0].GetF().Args[0].GetF().Args[0]
	guard.GetF().Args[1].GetLit().Value = &planpb.Literal_Sval{Sval: "SaLe%"}
	require.True(t, totalProbePrefix(guard))
	return q
}

func TestProbePrefixFallback(t *testing.T) {
	base := probePrefixCandidate(t)
	for _, name := range []string{
		"other sum", "join key", "hidden reference", "alias", "real filter", "shared probe",
		"missing domain", "stale domain", "missing stats", "missing ndv", "overestimate", "binary", "unicode", "collation conflict",
		"null pattern", "escape", "non ascii", "escaped", "multiple wildcards", "parameter", "memo",
	} {
		t.Run(name, func(t *testing.T) {
			q := DeepCopyQuery(base)
			domain := q.LocalRuntimeFilterDomains[0]
			join := q.Nodes[domain.SourceScanNodeId]
			agg := q.Nodes[planParents(q)[join.NodeId]]
			guard := agg.AggList[0].GetF().Args[0].GetF().Args[0]
			input, pattern := guard.GetF().Args[0], guard.GetF().Args[1]
			switch name {
			case "other sum":
				agg.AggList = append(agg.AggList, DeepCopyExpr(agg.AggList[0]))
			case "join key":
				join.OnList = append(join.OnList, DeepCopyExpr(join.ProjectList[0]))
			case "hidden reference":
				agg.AggList[1].PreparedNumeric = &planpb.PreparedNumericMetadata{StringDomainSource: DeepCopyExpr(input)}
			case "alias":
				join.ProjectList = append(join.ProjectList, DeepCopyExpr(join.ProjectList[0]))
			case "real filter":
				join.RuntimeFilterBuildList[0].Expr = DeepCopyExpr(input)
			case "shared probe":
				join.Children[1] = join.Children[0]
			case "missing domain":
				q.LocalRuntimeFilterDomains = nil
			case "stale domain":
				domain.Targets[0].ColumnName = "stale"
			case "missing stats":
				q.Nodes[domain.Targets[0].ScanNodeId].Stats = nil
			case "missing ndv":
				domain.Targets[0].ProbeNdv = 0
			case "overestimate":
				domain.BuildRows = join.Stats.Outcnt + 1
			case "binary":
				pattern.GetLit().IsBin = true
			case "unicode":
				input.Typ.Charset = uint32(types.CharsetUTF8MB4UnicodeCI)
			case "collation conflict":
				pattern.Typ.CollationMergeConflict = true
			case "null pattern":
				pattern.GetLit().Isnull = true
			case "escape":
				guard.GetF().Args = append(guard.GetF().Args, makePlan2StringConstExprWithType("!"))
			case "non ascii":
				pattern.GetLit().Value = &planpb.Literal_Sval{Sval: "sâle%"}
			case "escaped":
				pattern.GetLit().Value = &planpb.Literal_Sval{Sval: "a\\%%"}
			case "multiple wildcards":
				pattern.GetLit().Value = &planpb.Literal_Sval{Sval: "abc%%"}
			case "parameter":
				pattern.GetLit().Src = GetColExpr(pattern.Typ, 0, 1)
			case "memo":
				guard.AuxId = -1
			}
			before := DeepCopyQuery(q)
			pushdownProbePrefix(q)
			require.True(t, proto.Equal(before, q))
		})
	}
}

// Run the real CASE before and after projection with duplicate keys on both
// sides. Model domain pass-through by including a missing key with malformed
// text in the projected batch.
func TestProbePrefixCaseValues(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	q := probePrefixCandidate(t)
	domain := q.LocalRuntimeFilterDomains[0]
	probe := q.Nodes[domain.Targets[0].ScanNodeId]
	agg := q.Nodes[planParents(q)[domain.SourceScanNodeId]]
	original := DeepCopyExpr(agg.AggList[0].GetF().Args[0])
	// Permute the physical columns, leaving the projected positions alone.
	cols := probe.TableDef.Cols
	cols[0], cols[1] = cols[1], cols[0]
	probe.ProjectList[0].GetCol().ColPos = 1
	probe.ProjectList[1].GetCol().ColPos = 0
	pushdownProbePrefix(q)
	require.Len(t, ValidLocalRuntimeFilterDomains(q), 1)
	moved := probe.ProjectList[1]
	require.True(t, totalProbePrefix(moved))
	require.Zero(t, moved.GetF().Args[0].GetCol().ColPos)
	rewritten := agg.AggList[0].GetF().Args[0]
	require.True(t, proto.Equal(original.GetF().Args[1], rewritten.GetF().Args[1]))
	require.True(t, proto.Equal(original.GetF().Args[2], rewritten.GetF().Args[2]))

	values := []string{"sale", "SâLÉ now", "x", "", "sal", "S\xffle", "SALE\xff"}
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	text := types.NewWithCharset(types.T_varchar, 25, 0, types.CharsetUTF8)
	input.Vecs[0] = vector.NewVec(text, proc.Mp())
	for i, value := range values {
		require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte(value), i == 3, proc.Mp()))
	}
	input.SetRowCount(len(values))
	flags, free, err := colexec.GetReadonlyResultFromExpression(proc, moved, []*batch.Batch{input})
	require.NoError(t, err)
	defer free()
	require.Equal(t, []bool{true, true, false, false, false, false, true}, vector.MustFixedColWithTypeCheck[bool](flags))
	require.True(t, flags.IsNull(3))
	require.Less(t, flags.Size(), input.Vecs[0].Size())

	// The same matched input positions feed both CASE evaluations.
	matched := []int{0, 1, 0, 1, 2, 3, 4, 6}
	evaluate := func(expr *planpb.Expr, source *vector.Vector) []types.Decimal128 {
		joined := batch.NewWithSize(3)
		defer joined.Clean(proc.Mp())
		joined.Vecs[0] = vector.NewVec(*source.GetType(), proc.Mp())
		decimal := types.New(types.T_decimal64, 15, 2)
		joined.Vecs[1] = vector.NewVec(decimal, proc.Mp())
		joined.Vecs[2] = vector.NewVec(decimal, proc.Mp())
		for i, pos := range matched {
			require.NoError(t, joined.Vecs[0].UnionOne(source, int64(pos), proc.Mp()))
			price := types.Decimal64(999999999999999 - i)
			require.NoError(t, vector.AppendFixed(joined.Vecs[1], price, false, proc.Mp()))
			require.NoError(t, vector.AppendFixed(joined.Vecs[2], types.Decimal64(i), false, proc.Mp()))
		}
		joined.SetRowCount(len(matched))
		out, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{joined})
		require.NoError(t, err)
		defer free()
		require.False(t, out.HasNull())
		return append([]types.Decimal128(nil), vector.MustFixedColWithTypeCheck[types.Decimal128](out)...)
	}
	require.Equal(t, evaluate(original, input.Vecs[0]), evaluate(rewritten, flags))
}
