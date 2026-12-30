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

package motrace

import (
	"context"
	"encoding/json"
	"errors"
	db_holder "github.com/matrixorigin/matrixone/pkg/util/export/etl/db"
	"github.com/stretchr/testify/require"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

type capacityExecPlan struct {
	dummySerializableExecPlan
	payload         []byte
	marshals, frees int
}

func (p *capacityExecPlan) Marshal(context.Context) []byte { p.marshals++; return p.payload }
func (p *capacityExecPlan) Free()                          { p.frees++ }

func statementCapacityValues(rowValues []string) map[string]string {
	result := make(map[string]string)
	for i, c := range SingleStatementTable.Columns {
		result[c.Name] = rowValues[i]
	}
	return result
}

func TestStatementInfoCapacityAndPlanOwnership(t *testing.T) {
	provider := GetTracerProvider()
	old := provider.disableSqlWriter
	t.Cleanup(func() { provider.disableSqlWriter = old })
	for _, disable := range []bool{false, true} {
		provider.disableSqlWriter = disable
		originalError := errors.New(strings.Repeat("e", db_holder.StatementInfoTextLimit) + "tail")
		plan := &capacityExecPlan{payload: []byte(`{"plan":"` + strings.Repeat("p", db_holder.StatementInfoTextLimit) + `"}`)}
		s := &StatementInfo{Statement: []byte(strings.Repeat("🙂", 20000)), Error: originalError, ExecPlan: plan, Status: StatementStatusFailed, end: true}
		s.statsArray.Init()
		key := s.Key(time.Second)
		row := SingleStatementTable.GetRow(context.Background())
		s.FillRow(context.Background(), row)
		first := statementCapacityValues(row.ToStrings())
		for _, name := range []string{"statement", "error"} {
			require.LessOrEqual(t, len(first[name]), db_holder.StatementInfoTextLimit)
			require.True(t, utf8.ValidString(first[name]))
			require.True(t, strings.HasSuffix(first[name], db_holder.StatementInfoTruncationMarker))
		}
		var summary map[string]any
		require.NoError(t, json.Unmarshal([]byte(first["exec_plan"]), &summary))
		require.Equal(t, float64(len(plan.payload)), summary["original_bytes"])
		s.FillRow(context.Background(), row)
		require.Equal(t, first, statementCapacityValues(row.ToStrings()))
		require.Equal(t, 1, plan.marshals)
		require.Same(t, originalError, s.Error)
		require.Equal(t, key, s.Key(time.Second))
		other := &StatementInfo{Error: errors.New(strings.Repeat("e", db_holder.StatementInfoTextLimit) + "different"), Status: StatementStatusFailed}
		require.NotEqual(t, s.Key(time.Second), other.Key(time.Second))
		s.Free()
		require.Equal(t, 1, plan.frees)
		require.Nil(t, s.jsonByte)
		row.Free()
	}
}

func TestStatementInfoAggregationCapacity(t *testing.T) {
	provider := GetTracerProvider()
	old := provider.enableStmtMerge
	t.Cleanup(func() { provider.enableStmtMerge = old })
	ctx := context.WithValue(context.Background(), DurationKey, time.Second)
	for _, merge := range []bool{false, true} {
		provider.enableStmtMerge = merge
		for _, largeFirst := range []bool{false, true} {
			text := "select 1"
			if largeFirst {
				text = strings.Repeat("你", 30000)
			}
			source := &StatementInfo{Statement: []byte(text), Status: StatementStatusSuccess, Duration: time.Millisecond}
			source.statsArray.Init()
			aggregate := StatementInfoNew(source, ctx).(*StatementInfo)
			require.LessOrEqual(t, aggregate.StmtBuilder.Len(), db_holder.StatementInfoTextLimit)
			for range 12 {
				next := &StatementInfo{Statement: []byte(strings.Repeat("你", 2000)), Duration: time.Millisecond, ResultCount: 1}
				next.statsArray.Init()
				StatementInfoUpdate(ctx, aggregate, next)
			}
			require.Equal(t, int64(13), aggregate.AggrCount)
			require.Equal(t, int64(12), aggregate.ResultCount)
			require.Equal(t, 13*time.Millisecond, aggregate.Duration)
			require.LessOrEqual(t, aggregate.StmtBuilder.Len(), db_holder.StatementInfoTextLimit)
			row := SingleStatementTable.GetRow(ctx)
			aggregate.FillRow(ctx, row)
			first := statementCapacityValues(row.ToStrings())
			require.True(t, strings.HasPrefix(first["statement"], "/* 13 queries */ \n"))
			require.LessOrEqual(t, len(first["statement"]), db_holder.StatementInfoTextLimit)
			require.True(t, utf8.ValidString(first["statement"]))
			if merge || largeFirst {
				require.True(t, strings.HasSuffix(first["statement"], db_holder.StatementInfoTruncationMarker))
			} else {
				require.Equal(t, "/* 13 queries */ \nselect 1", first["statement"])
			}
			aggregate.FillRow(ctx, row)
			require.Equal(t, first, statementCapacityValues(row.ToStrings()))
			aggregate.end = true
			aggregate.Free()
			require.Zero(t, aggregate.StmtBuilder.Len())
			row.Free()
		}
	}
	provider.enableStmtMerge = false
	text := strings.Repeat("a", db_holder.StatementInfoTextLimit-len("/* 9 queries */ \n"))
	s := &StatementInfo{Statement: []byte(text), AggrCount: 9}
	s.statsArray.Init()
	row := SingleStatementTable.GetRow(ctx)
	defer row.Free()
	s.FillRow(ctx, row)
	require.Equal(t, "/* 9 queries */ \n"+text, statementCapacityValues(row.ToStrings())["statement"])
	s.AggrCount = 10
	s.FillRow(ctx, row)
	got := statementCapacityValues(row.ToStrings())["statement"]
	require.Len(t, got, db_holder.StatementInfoTextLimit)
	require.True(t, strings.HasSuffix(got, db_holder.StatementInfoTruncationMarker))
}
