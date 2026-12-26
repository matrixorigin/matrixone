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

package iscp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	planbuilder "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type recordingMVRowIDReader struct {
	snapshots [][]types.TS
}

type controlledMVRowIDReader struct {
	rows [][]any
	err  error
}

type budgetedMVRowIDReader struct {
	calls   int
	payload []byte
}

func (r *budgetedMVRowIDReader) ReadRowsByRowID(
	_ context.Context, rowids []types.Rowid, _ types.TS, columns []string,
	_ *mpool.MPool, budget *engine.RowIDReadBudget,
) ([][]any, error) {
	r.calls++
	rows := make([][]any, 0, len(rowids))
	for _, id := range rowids {
		if err := budget.Charge(128 + 128*len(columns) + 2*len(r.payload)); err != nil {
			return nil, err
		}
		rows = append(rows, []any{int64(id.GetRowOffset()), r.payload})
	}
	return rows, nil
}

func (r *controlledMVRowIDReader) ReadRowsByRowID(
	context.Context, []types.Rowid, types.TS, []string, *mpool.MPool, *engine.RowIDReadBudget,
) ([][]any, error) {
	return r.rows, r.err
}

func (r *recordingMVRowIDReader) ReadRowsByRowID(
	_ context.Context,
	rowids []types.Rowid,
	snapshot types.TS,
	_ []string,
	_ *mpool.MPool,
	_ *engine.RowIDReadBudget,
) ([][]any, error) {
	call := make([]types.TS, len(rowids))
	rows := make([][]any, len(rowids))
	for i := range rowids {
		call[i] = snapshot
		rows[i] = []any{int64(rowids[i].GetRowOffset())}
	}
	r.snapshots = append(r.snapshots, call)
	return rows, nil
}

var _ engine.RowIDReader = (*recordingMVRowIDReader)(nil)

func TestMaterializedViewSourceColumnTypesPreservesTemporalPrecision(t *testing.T) {
	tableDef := &planpb.TableDef{Cols: []*planpb.ColDef{
		{Name: "event_time", Typ: planpb.Type{Id: int32(types.T_datetime), Scale: 0}},
		{Name: "duration", Typ: planpb.Type{Id: int32(types.T_int64), Scale: 0}},
	}}

	got, err := materializedViewSourceColumnTypes(tableDef, []string{"event_time", "duration"})
	require.NoError(t, err)
	require.Equal(t, int32(6), got[0].Scale)
	require.Equal(t, int32(0), got[1].Scale)
}

func TestReadMaterializedViewDeletedRowsUsesPreCommitSnapshot(t *testing.T) {
	var block types.Blockid
	commitA := types.BuildTS(20, 3)
	commitB := types.BuildTS(30, 1)
	deletes := []materializedViewChangeRow{
		{RowID: types.NewRowid(&block, 1), CommitTS: commitA},
		{RowID: types.NewRowid(&block, 2), CommitTS: commitB},
		{RowID: types.NewRowid(&block, 3), CommitTS: commitA},
	}
	reader := &recordingMVRowIDReader{}
	rows, err := readMaterializedViewDeletedRows(t.Context(), reader, deletes, types.BuildTS(10, 0), []string{"id"})
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}, {int64(2)}, {int64(3)}}, rows)
	require.Equal(t, [][]types.TS{{commitA.Prev(), commitA.Prev()}, {commitB.Prev()}}, reader.snapshots)
}

func TestReadMaterializedViewDeletedRowsFailureBoundaries(t *testing.T) {
	var block types.Blockid
	deletes := []materializedViewChangeRow{{RowID: types.NewRowid(&block, 1)}}
	sourceErr := errors.New("row lookup failed")

	_, err := readMaterializedViewDeletedRows(t.Context(), &controlledMVRowIDReader{err: sourceErr}, deletes, types.BuildTS(10, 0), []string{"id"})
	require.ErrorIs(t, err, sourceErr)
	_, err = readMaterializedViewDeletedRows(t.Context(), &controlledMVRowIDReader{}, deletes, types.BuildTS(10, 0), []string{"id"})
	require.ErrorContains(t, err, "returned 0 rows for 1 deletes")
}

func TestVisitMaterializedViewDeletedRowsSplitsHistoricalBudget(t *testing.T) {
	var block types.Blockid
	deletes := make([]materializedViewChangeRow, 256)
	for i := range deletes {
		deletes[i] = materializedViewChangeRow{
			RowID:    types.NewRowid(&block, uint32(i)),
			CommitTS: types.BuildTS(20, 0),
		}
	}
	reader := &budgetedMVRowIDReader{payload: make([]byte, 32768)}
	seen := make(map[int64]bool, len(deletes))
	chunks := 0
	err := visitMaterializedViewDeletedRows(t.Context(), reader, deletes,
		types.BuildTS(10, 0), []string{"k", "payload"},
		func(rows []materializedViewChangeRow) error {
			chunks++
			for _, row := range rows {
				key := row.Values["k"].(int64)
				require.False(t, seen[key])
				seen[key] = true
				require.Len(t, row.Values["payload"].([]byte), 32768)
			}
			return nil
		})
	require.NoError(t, err)
	require.Len(t, seen, len(deletes))
	require.Greater(t, chunks, 1)
	require.Greater(t, reader.calls, chunks, "the first whole-batch lookup must hit the budget")

	tooLarge := &budgetedMVRowIDReader{payload: make([]byte, engine.MaxRowIDReadBytes/2+1)}
	err = visitMaterializedViewDeletedRows(t.Context(), tooLarge, deletes[:1],
		types.BuildTS(10, 0), []string{"k", "payload"},
		func([]materializedViewChangeRow) error { t.Fatal("oversized row must not be applied"); return nil })
	require.ErrorIs(t, err, engine.ErrRowIDReadLimit)
}

func TestMaterializedViewDeletedHistoricalJSONDelta(t *testing.T) {
	jsonValue, err := bytejson.ParseFromString(`{"message":"O'Reilly"}`)
	require.NoError(t, err)
	binaryValue, err := jsonValue.Marshal()
	require.NoError(t, err)
	var block types.Blockid
	reader := &controlledMVRowIDReader{rows: [][]any{{binaryValue}}}
	deleted, err := readMaterializedViewDeletedRows(t.Context(), reader,
		[]materializedViewChangeRow{{RowID: types.NewRowid(&block, 1)}},
		types.BuildTS(10, 0), []string{"payload"})
	require.NoError(t, err)
	typ := types.T_json.ToType()
	desc := &incrementalDescription{SourceColumns: []string{"payload"}}
	cte, err := materializedViewDeltaSourceCTE(t.Context(), desc, []*types.Type{&typ},
		[]materializedViewChangeRow{{Values: map[string]any{"payload": deleted[0][0]}}})
	require.NoError(t, err)
	require.Contains(t, cte, "O\\'Reilly")
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "WITH "+cte+" SELECT * FROM src", 1)
	require.NoError(t, err)
	stmt.Free()
}

func TestMaterializedViewDeltaSQLIsBatchedAndReparseable(t *testing.T) {
	desc := &incrementalDescription{
		SourceAlias: "e", SourceColumns: []string{"duration", "event_ts", "region", "service", "status"},
		Filter: "e.region = 'us'",
		Groups: []incrementalGroup{
			{Expression: "e.service", OutputColumn: "service"},
			{Expression: "date_trunc('minute', e.event_ts)", OutputColumn: "minute"},
		},
		Aggregates: []incrementalAggregate{
			{Kind: "count_star", OutputColumn: "requests"},
			{Kind: "sum", InputExpression: "case when e.status >= 500 then 1 else 0 end", OutputColumn: "errors", StateSumColumn: "__sum_sum", StateCountColumn: "__sum_count"},
			{Kind: "avg", InputExpression: "e.duration", OutputColumn: "avg_duration", StateSumColumn: "__avg_sum", StateCountColumn: "__avg_count"},
		},
		RowCountColumn: "__row_count",
	}
	floatType, datetimeType := types.T_float64.ToType(), types.T_datetime.ToTypeWithScale(6)
	regionType, serviceType, statusType := types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_int64.ToType()
	columnTypes := []*types.Type{&floatType, &datetimeType, &regionType, &serviceType, &statusType}
	rows := []materializedViewChangeRow{
		{Values: map[string]any{"duration": 10.0, "event_ts": types.DatetimeFromClock(2026, 8, 20, 10, 1, 2, 0), "region": []byte("us"), "service": []byte("api"), "status": int64(503)}},
		{Values: map[string]any{"duration": 5.0, "event_ts": types.DatetimeFromClock(2026, 8, 20, 10, 1, 30, 0), "region": []byte("us"), "service": []byte("api"), "status": int64(200)}},
	}
	source, err := materializedViewDeltaSourceCTE(t.Context(), desc, columnTypes, rows)
	desc.GroupKeyColumn = "__group_key"
	cte := "WITH " + source + materializedViewDeltaUpsertSQL(desc, sqlquote.QualifiedIdent("obs", "mv"), false)
	require.NoError(t, err)
	require.Equal(t, 2, strings.Count(cte, "ROW("))
	require.Contains(t, cte, "CAST(10 AS DOUBLE)")
	require.Contains(t, cte, "AS DATETIME(6)")
	require.Contains(t, cte, "date_trunc('minute', e.event_ts)")
	require.Contains(t, cte, "case when e.status >= 500 then 1 else 0 end")
	require.NotContains(t, cte, "select count(*) from")

	for _, deleting := range []bool{false, true} {
		upsert := "WITH " + source + materializedViewDeltaUpsertSQL(desc, sqlquote.QualifiedIdent("obs", "mv"), deleting)
		stmt, parseErr := parsers.ParseOne(t.Context(), dialect.MYSQL, upsert, 1)
		require.NoError(t, parseErr, upsert)
		stmt.Free()
		require.Contains(t, upsert, "VALUES(`__sum_sum`)")
		require.Contains(t, upsert, "serial_full(d.__mo_g_0,d.__mo_g_1)")
		require.Contains(t, upsert, "sum(e.duration)")
		require.NotContains(t, upsert, "__mo_sign")
	}
}

func TestMaterializedViewDeltaExecOptionsAdvanceStatementBoundary(t *testing.T) {
	opts := materializedViewDeltaExecOptions(nil)
	require.False(t, opts.DisableIncrStatement(),
		"successive delta DML must finalize preceding workspace writes as separate statements")
}

func TestMaterializedViewDeltaRequiresInternalSQLExecutor(t *testing.T) {
	service := "materialized-view-delta-missing-executor"
	moruntime.SetupServiceBasedRuntime(service, moruntime.NewRuntime(metadata.ServiceType_CN, service, zap.NewNop()))
	require.PanicsWithValue(t, "missing internal SQL executor", func() {
		_, _ = execMaterializedViewDeltaSQL(t.Context(), "select 1", service, nil)
	})
}

func TestDecodeIncrementalDescriptionVersionAndDistinctState(t *testing.T) {
	base := incrementalDescription{
		Version: 2, Strategy: "hybrid-state", SourceDatabase: "db", SourceTable: "events", SourceAlias: "e", SourceColumns: []string{"service", "trace_id"},
		Groups: []incrementalGroup{{Expression: "e.service", OutputColumn: "service"}},
		Aggregates: []incrementalAggregate{{
			Kind: "count_distinct", InputExpression: "e.trace_id", OutputColumn: "traces", StateIndex: 1,
		}},
		GroupKeyColumn: "__key", RowCountColumn: "__rows", StateColumns: []string{"__rows", "__key"}, StateTable: "__state",
	}
	encode := func(desc incrementalDescription) string {
		b, err := json.Marshal(desc)
		require.NoError(t, err)
		return base64.StdEncoding.EncodeToString(b)
	}
	_, err := decodeIncrementalDescription(encode(base))
	require.NoError(t, err)

	missingState := base
	missingState.StateTable = ""
	_, err = decodeIncrementalDescription(encode(missingState))
	require.ErrorContains(t, err, "auxiliary state")

	future := base
	future.Version = 4
	_, err = decodeIncrementalDescription(encode(future))
	require.ErrorContains(t, err, "unsupported materialized view incremental specification version")
}

func TestDecodeUnionAllIncrementalDescription(t *testing.T) {
	branch := func(id int, table string) *incrementalDescription {
		return &incrementalDescription{
			Version: 3, Strategy: "direct-delta", BranchID: id,
			SourceDatabase: "obs", SourceTable: table, SourceAlias: "e",
			SourceColumns:  []string{"service"},
			Groups:         []incrementalGroup{{Expression: "e.service", OutputColumn: "service"}},
			Aggregates:     []incrementalAggregate{{Kind: "count_star", OutputColumn: "requests"}},
			GroupKeyColumn: "__key", RowCountColumn: "__rows", StateColumns: []string{"__rows", "__key"},
		}
	}
	desc := incrementalDescription{
		Version: 3, Strategy: "union-all", SourceAlias: "__union__",
		GroupKeyColumn: "__key", RowCountColumn: "__rows", StateColumns: []string{"__rows", "__key"},
		Branches: []incrementalBranch{{Description: branch(1, "events")}, {Description: branch(2, "archive")}},
	}
	encoded := encodeMaterializedViewIncrementalDescription(t, desc)
	decoded, err := decodeIncrementalDescription(encoded)
	require.NoError(t, err)
	require.Len(t, materializedViewLeafDescriptions(decoded), 2)

	desc.Branches[1].Description.BranchID = 1
	_, err = decodeIncrementalDescription(encodeMaterializedViewIncrementalDescription(t, desc))
	require.ErrorContains(t, err, "duplicate materialized view UNION ALL branch identity")
	desc.Branches[1].Description.BranchID = 2
	desc.Branches[1].Description.GroupKeyColumn = "__other"
	_, err = decodeIncrementalDescription(encodeMaterializedViewIncrementalDescription(t, desc))
	require.ErrorContains(t, err, "invalid materialized view UNION ALL branch specification")
}

func TestDecodeIncrementalDescriptionRejectsIncompleteOperators(t *testing.T) {
	base := incrementalDescription{
		Version: 2, Strategy: "direct-delta", SourceDatabase: "db", SourceTable: "events", SourceAlias: "e", SourceColumns: []string{"service", "value"},
		Groups:         []incrementalGroup{{Expression: "e.service", OutputColumn: "service"}},
		GroupKeyColumn: "__key", RowCountColumn: "__rows", StateColumns: []string{"__rows", "__key"},
	}
	encode := func(desc incrementalDescription) string {
		b, err := json.Marshal(desc)
		require.NoError(t, err)
		return base64.StdEncoding.EncodeToString(b)
	}
	tests := []struct {
		name    string
		mutate  func(*incrementalDescription)
		wantErr string
	}{
		{name: "invalid json", mutate: nil, wantErr: "invalid materialized view incremental specification"},
		{name: "incomplete description", mutate: func(d *incrementalDescription) { d.SourceAlias = "" }, wantErr: "incomplete materialized view incremental specification"},
		{name: "missing source identity", mutate: func(d *incrementalDescription) { d.SourceDatabase = "" }, wantErr: "incomplete materialized view incremental specification"},
		{name: "missing group key", mutate: func(d *incrementalDescription) { d.GroupKeyColumn = "" }, wantErr: "incomplete materialized view incremental specification"},
		{name: "incomplete group", mutate: func(d *incrementalDescription) { d.Groups[0].Expression = "" }, wantErr: "invalid materialized view incremental group"},
		{name: "count column input", mutate: func(d *incrementalDescription) { d.Aggregates = []incrementalAggregate{{Kind: "count_column"}} }, wantErr: "incremental COUNT requires an input"},
		{name: "sum state", mutate: func(d *incrementalDescription) {
			d.Aggregates = []incrementalAggregate{{Kind: "sum", InputExpression: "e.value"}}
		}, wantErr: "incremental SUM requires input and state"},
		{name: "sum group key state", mutate: func(d *incrementalDescription) {
			d.GroupKeyColumn = "__key"
			d.Aggregates = []incrementalAggregate{{Kind: "sum", InputExpression: "e.value", StateCountColumn: "__count"}}
		}, wantErr: "incremental SUM requires input and state"},
		{name: "avg state", mutate: func(d *incrementalDescription) {
			d.Aggregates = []incrementalAggregate{{Kind: "avg", InputExpression: "e.value"}}
		}, wantErr: "incremental AVG requires input and state"},
		{name: "min input", mutate: func(d *incrementalDescription) { d.Aggregates = []incrementalAggregate{{Kind: "min"}} }, wantErr: "incremental MIN requires an input"},
		{name: "max input", mutate: func(d *incrementalDescription) { d.Aggregates = []incrementalAggregate{{Kind: "max"}} }, wantErr: "incremental MAX requires an input"},
		{name: "distinct state", mutate: func(d *incrementalDescription) {
			d.Aggregates = []incrementalAggregate{{Kind: "count_distinct", InputExpression: "e.value", StateIndex: 1}}
		}, wantErr: "requires versioned auxiliary state"},
		{name: "unknown aggregate", mutate: func(d *incrementalDescription) { d.Aggregates = []incrementalAggregate{{Kind: "median"}} }, wantErr: "is not supported"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			encoded := base64.StdEncoding.EncodeToString([]byte("{"))
			if tc.mutate != nil {
				desc := base
				desc.Groups = append([]incrementalGroup(nil), base.Groups...)
				tc.mutate(&desc)
				encoded = encode(desc)
			}
			_, err := decodeIncrementalDescription(encoded)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestMaterializedViewRebuildGroups(t *testing.T) {
	desc := &incrementalDescription{Strategy: "direct-delta"}
	require.False(t, desc.RebuildGroups(true))
	desc.Strategy = "hybrid-state"
	desc.Aggregates = []incrementalAggregate{{Kind: "min"}}
	require.False(t, desc.RebuildGroups(false))
	require.True(t, desc.RebuildGroups(true))
	desc.Strategy = "hybrid-affected-group"
	desc.Aggregates = nil
	require.True(t, desc.RebuildGroups(false))
	require.True(t, desc.RebuildGroups(true))
}

func TestMaterializedViewDeltaAggregateStateSQLBranches(t *testing.T) {
	desc := &incrementalDescription{
		GroupKeyColumn: "__group_key", RowCountColumn: "__row_count",
		Groups: []incrementalGroup{{OutputColumn: "service"}},
		Aggregates: []incrementalAggregate{
			{Kind: "count_star", OutputColumn: "n"},
			{Kind: "sum", OutputColumn: "total2", StateSumColumn: "__sum", StateCountColumn: "__sum_count"},
			{Kind: "avg", OutputColumn: "average", StateSumColumn: "__avg", StateCountColumn: "__avg_count"},
			{Kind: "min", OutputColumn: "minimum"},
			{Kind: "max", OutputColumn: "maximum"},
			{Kind: "count_distinct", OutputColumn: "distinct_n"},
		},
	}
	upsert := strings.Join(materializedViewDeltaUpsertSets(desc, false), "\n")
	require.Contains(t, upsert, "`n` = `n` + VALUES(`n`)")
	require.Contains(t, upsert, "`__sum_count` = `__sum_count` + VALUES(`__sum_count`)")
	require.Contains(t, upsert, "`__sum` = coalesce(`__sum`,0) + coalesce(VALUES(`__sum`),0)")
	require.Contains(t, upsert, "`__avg` = coalesce(`__avg`,0) + coalesce(VALUES(`__avg`),0)")
	require.Contains(t, upsert, "least(`minimum`,VALUES(`minimum`))")
	require.Contains(t, upsert, "greatest(`maximum`,VALUES(`maximum`))")

	retract := strings.Join(materializedViewDeltaUpsertSets(desc, true), "\n")
	require.Contains(t, retract, "`n` = `n` - VALUES(`n`)")
	require.Contains(t, retract, "`__sum` = coalesce(`__sum`,0) - coalesce(VALUES(`__sum`),0)")
	require.Contains(t, retract, "`__avg_count` = `__avg_count` - VALUES(`__avg_count`)")

	columns, values := materializedViewDeltaInsertProjection(desc, "d")
	require.Equal(t, len(columns), len(values))
	require.Contains(t, strings.Join(values, ","), "CAST(0 AS BIGINT)")
	require.Contains(t, strings.Join(values, ","), "THEN NULL")
	require.Equal(t, []string{"7", "d.__mo_g_0"}, materializedViewGroupKeySQL(&incrementalDescription{BranchID: 7}, []string{"d.__mo_g_0"}))

	info := &ConsumerInfo{SrcTables: []TableInfo{{DBName: "db", TableName: "events", TableID: 1}}}
	matched, ok := materializedViewSourceForBranch(info, &incrementalDescription{SourceDatabase: "DB", SourceTable: "EVENTS"})
	require.True(t, ok)
	require.Len(t, matched, 1)
	_, ok = materializedViewSourceForBranch(info, &incrementalDescription{SourceDatabase: "other", SourceTable: "events"})
	require.False(t, ok)
	branches := materializedViewLeafDescriptions(&incrementalDescription{Strategy: "union-all", Branches: []incrementalBranch{{}, {Description: desc}}})
	require.Len(t, branches, 1)
	_, ok = materializedViewSourceForBranch(nil, desc)
	require.False(t, ok)
}

func TestMaterializedViewDeltaTransportAvoidsUserSignColumns(t *testing.T) {
	desc := &incrementalDescription{
		SourceAlias: "e", SourceColumns: []string{"__mo_sign", "__MO_SIGN_1"},
		Groups: []incrementalGroup{{Expression: "e.__mo_sign", OutputColumn: "g"}},
		Aggregates: []incrementalAggregate{
			{Kind: "sum", InputExpression: "e.__MO_SIGN_1", OutputColumn: "total"},
			{Kind: "count_distinct", InputExpression: "e.__MO_SIGN_1", OutputColumn: "n", StateIndex: 1},
		},
	}
	typ := types.T_int64.ToType()
	rows := []materializedViewChangeRow{{
		Values: map[string]any{"__mo_sign": int64(7), "__mo_sign_1": int64(10)},
	}}
	source, err := materializedViewDeltaSourceCTE(t.Context(), desc, []*types.Type{&typ, &typ}, rows)
	require.NoError(t, err)
	sql := materializedViewDeltaUpsertSQL(desc, "target", false)
	delta, _, ok := strings.Cut(sql, " INSERT INTO ")
	require.True(t, ok)
	ctes := []string{"WITH " + source + delta, "WITH " + source + materializedViewDistinctDeltaCTE(desc, desc.Aggregates[1])}
	for i, table := range []string{"delta", "distinct_delta"} {
		// Bind the complete generated query; parsing alone misses an ambiguous
		// column even when every token and identifier is individually valid.
		statement, err := parsers.ParseOne(t.Context(), dialect.MYSQL, ctes[i]+" SELECT * FROM "+table, 1)
		require.NoError(t, err)
		_, err = planbuilder.BuildPlan(planbuilder.NewMockCompilerContext(false, nil), statement, false, nil)
		statement.Free()
		require.NoError(t, err, ctes[i])
	}
}

func TestMaterializedViewDeltaSourceCTEValidation(t *testing.T) {
	desc := &incrementalDescription{
		SourceAlias: "e", SourceColumns: []string{"service"},
		Groups:         []incrementalGroup{{Expression: "e.service", OutputColumn: "service"}},
		Aggregates:     []incrementalAggregate{{Kind: "count_star", OutputColumn: "rows"}},
		RowCountColumn: "__rows",
	}
	varcharType := types.T_varchar.ToType()
	_, err := materializedViewDeltaSourceCTE(t.Context(), desc, []*types.Type{&varcharType}, []materializedViewChangeRow{{
		Values: map[string]any{},
	}})
	require.ErrorContains(t, err, "missing column")

	for _, typ := range []*types.Type{
		mvTypePtr(types.T_time.ToTypeWithScale(3)),
		mvTypePtr(types.T_datetime.ToTypeWithScale(4)),
		mvTypePtr(types.T_timestamp.ToTypeWithScale(5)),
		mvTypePtr(types.T_decimal64.ToType()),
	} {
		require.NotEmpty(t, materializedViewDeltaSQLType(typ))
	}
}

func TestMaterializedViewDeltaSourceCTEHistoricalTime(t *testing.T) {
	value, err := types.ParseTime("12:34:56.123456", 6)
	require.NoError(t, err)
	typ := types.T_time.ToTypeWithScale(6)
	desc := &incrementalDescription{SourceColumns: []string{"event_time"}}
	cte, err := materializedViewDeltaSourceCTE(t.Context(), desc, []*types.Type{&typ}, []materializedViewChangeRow{{
		Values: map[string]any{"event_time": value},
	}})
	require.NoError(t, err)
	require.Contains(t, cte, "'12:34:56.123456'")
	_, err = parsers.ParseOne(t.Context(), dialect.MYSQL, "WITH "+cte+" SELECT * FROM src", 1)
	require.NoError(t, err)
}

func mvTypePtr(typ types.Type) *types.Type { return &typ }

func TestMaterializedViewDeltaDeleteCleanupUsesNullableGroupIdentity(t *testing.T) {
	desc := &incrementalDescription{
		Version:        2,
		Strategy:       "direct-delta",
		SourceAlias:    "e",
		SourceColumns:  []string{"service"},
		Groups:         []incrementalGroup{{Expression: "e.service", OutputColumn: "service"}},
		Aggregates:     []incrementalAggregate{{Kind: "count_star", OutputColumn: "requests"}},
		GroupKeyColumn: "__group_key",
		RowCountColumn: "__row_count",
		StateColumns:   []string{"__row_count", "__group_key"},
	}
	info := &ConsumerInfo{DBName: "obs", TableName: "mv"}
	varcharType := types.T_varchar.ToType()
	rows := []materializedViewChangeRow{
		{Values: map[string]any{"service": nil}},
		{Values: map[string]any{"service": []byte("api")}},
	}

	service := "materialized-view-nullable-delete-cleanup"
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, zap.NewNop())
	moruntime.SetupServiceBasedRuntime(service, rt)
	var sqls []string
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		sqls = append(sqls, sql)
		return executor.Result{}, nil
	}))

	require.NoError(t, applyMaterializedViewDeltaRows(
		t.Context(), service, nil, info, desc, []*types.Type{&varcharType}, rows, true,
	))
	require.Len(t, sqls, 2)
	require.Contains(t, sqls[0], "serial_full(d.__mo_g_0)")
	recorded := strings.Join(sqls, "\n")
	require.Contains(t, recorded, "DELETE FROM `obs`.`mv` WHERE `__row_count` <= 0")
}

func TestMaterializedViewDeltaCTEReportsOversizedRows(t *testing.T) {
	desc := &incrementalDescription{
		SourceAlias: "e", SourceColumns: []string{"payload"},
		Groups:         []incrementalGroup{{Expression: "e.payload", OutputColumn: "payload"}},
		Aggregates:     []incrementalAggregate{{Kind: "count_star", OutputColumn: "rows"}},
		RowCountColumn: "__row_count",
	}
	varcharType := types.T_varchar.ToType()
	_, err := materializedViewDeltaSourceCTE(t.Context(), desc, []*types.Type{&varcharType}, []materializedViewChangeRow{{
		Values: map[string]any{"payload": []byte(strings.Repeat("x", materializedViewDeltaMaxSQL))},
	}})
	require.Error(t, err)
	require.True(t, errors.Is(err, errMaterializedViewDeltaSQLTooLarge))
}

func TestMaterializedViewDistinctTransitions(t *testing.T) {
	desc := &incrementalDescription{
		Strategy: "hybrid-state", SourceAlias: "e", SourceColumns: []string{"k", "v"},
		Groups:         []incrementalGroup{{Expression: "e.k", OutputColumn: "k"}},
		GroupKeyColumn: "__key", RowCountColumn: "__count", StateTable: "state",
	}
	typ := types.T_uint64.ToType()
	source, err := materializedViewDeltaSourceCTE(t.Context(), desc, []*types.Type{&typ, &typ}, []materializedViewChangeRow{
		{Values: map[string]any{"k": uint64(1), "v": uint64(10)}},
	})
	require.NoError(t, err)
	for _, kind := range []string{"count_distinct", "sum_distinct", "avg_distinct"} {
		agg := incrementalAggregate{Kind: kind, InputExpression: "e.v", OutputColumn: "result", StateIndex: 1, StateSumColumn: "__sum", StateCountColumn: "__n"}
		for _, deleting := range []bool{false, true} {
			statements := materializedViewDistinctDeltaStatements(desc, agg, "`state`", "`mv`", deleting)
			require.Len(t, statements, 2)
			require.Equal(t, kind != "count_distinct", strings.Contains(statements[0], "value_sum_delta"))
			for _, sql := range statements {
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "WITH "+source+sql, 1)
				require.NoError(t, err, sql)
				stmt.Free()
			}
		}
	}
}

func TestMaterializedViewDeltaExecutionPaths(t *testing.T) {
	service := "materialized-view-delta-execution-test"
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, zap.NewNop())
	moruntime.SetupServiceBasedRuntime(service, rt)
	var sqls []string
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		sqls = append(sqls, sql)
		return executor.Result{}, nil
	}))

	desc := &incrementalDescription{
		Version: 2, Strategy: "hybrid-state", SourceDatabase: "db", SourceTable: "events", SourceAlias: "e",
		SourceColumns: []string{"duration", "service", "trace_id"},
		Filter:        "e.duration >= 0",
		Groups:        []incrementalGroup{{Expression: "e.service", OutputColumn: "service"}},
		Aggregates: []incrementalAggregate{
			{Kind: "count_star", OutputColumn: "requests"},
			{Kind: "min", InputExpression: "e.duration", OutputColumn: "min_duration"},
			{Kind: "max", InputExpression: "e.duration", OutputColumn: "max_duration"},
			{Kind: "count_distinct", InputExpression: "e.trace_id", OutputColumn: "traces", StateIndex: 4},
		},
		GroupKeyColumn: "__group_key", RowCountColumn: "__row_count",
		StateColumns: []string{"__row_count", "__group_key"}, StateTable: "__state",
	}
	info := &ConsumerInfo{
		DBName: "db", TableName: "mv",
		Columns: []string{"service", "requests", "min_duration", "max_duration", "traces"},
		RefreshSQL: "SELECT e.service AS service, count(*) AS requests, min(e.duration) AS min_duration, " +
			"max(e.duration) AS max_duration, count(distinct e.trace_id) AS traces, " +
			"count(*) AS __row_count, serial_full(e.service) AS __group_key FROM events AS e " +
			"WHERE e.duration >= 0 GROUP BY e.service",
		SrcTables: []TableInfo{{DBName: "db", TableName: "events"}},
	}
	intType, varcharType := types.T_int64.ToType(), types.T_varchar.ToType()
	sourceTypes := []*types.Type{&intType, &varcharType, &varcharType}
	rows := []materializedViewChangeRow{
		{Values: map[string]any{"duration": int64(10), "service": []byte("api"), "trace_id": []byte("t1")}},
		{Values: map[string]any{"duration": int64(20), "service": []byte("api"), "trace_id": []byte("t2")}},
	}

	require.NoError(t, applyMaterializedViewDeltaRows(t.Context(), service, nil, info, desc, sourceTypes, rows[:1], true))
	require.Contains(t, sqls[0], "SELECT 0,CAST(serial_full(")
	require.NotContains(t, strings.Join(sqls, "\n"), "INSERT INTO `obs`.`mv`")
	require.NoError(t, applyMaterializedViewDeltaRows(t.Context(), service, nil, info, desc, sourceTypes, rows[1:], false))
	require.NoError(t, recomputeMaterializedViewAffectedGroups(t.Context(), service, nil, info, desc, types.BuildTS(100, 7)))
	require.NoError(t, rebuildMaterializedViewDistinctState(t.Context(), service, nil, info, desc, types.BuildTS(100, 7)))

	joined := strings.Join(sqls, ";\n")
	require.Contains(t, joined, "ref_count")
	require.Contains(t, joined, "aggregate_index")
	require.Contains(t, joined, "100-7")
	require.NotContains(t, strings.ToLower(joined), "create table", "refresh must never recreate state by name")
}

func TestMaterializedViewDeltaExecutionFailureBoundaries(t *testing.T) {
	desc := &incrementalDescription{
		Version: 2, Strategy: "direct-delta", SourceDatabase: "db", SourceTable: "events", SourceAlias: "e", SourceColumns: []string{"service"},
		Groups:         []incrementalGroup{{Expression: "e.service", OutputColumn: "service"}},
		Aggregates:     []incrementalAggregate{{Kind: "count_star", OutputColumn: "requests"}},
		GroupKeyColumn: "__group_key", RowCountColumn: "__row_count",
		StateColumns: []string{"__row_count", "__group_key"},
	}
	info := &ConsumerInfo{DBName: "db", TableName: "mv"}
	varcharType := types.T_varchar.ToType()
	rows := []materializedViewChangeRow{
		{Values: map[string]any{"service": []byte("api")}},
		{Values: map[string]any{"service": []byte("api")}},
	}
	sourceErr := errors.New("delta statement failed")

	for _, tc := range []struct {
		name     string
		deleting bool
		failAt   int
	}{
		{name: "addition", failAt: 1},
		{name: "retraction", deleting: true, failAt: 1},
		{name: "delete cleanup", deleting: true, failAt: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := "materialized-view-delta-failure-" + strings.ReplaceAll(tc.name, " ", "-")
			rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, zap.NewNop())
			moruntime.SetupServiceBasedRuntime(service, rt)
			calls := 0
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.NewMemExecutor(func(string) (executor.Result, error) {
				calls++
				if calls == tc.failAt {
					return executor.Result{}, sourceErr
				}
				return executor.Result{}, nil
			}))
			err := applyMaterializedViewDeltaRows(t.Context(), service, nil, info, desc, []*types.Type{&varcharType}, rows, tc.deleting)
			require.ErrorIs(t, err, sourceErr)
			require.Equal(t, tc.failAt, calls)
		})
	}
}
