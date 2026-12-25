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

package mysql

import (
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestMCAPSyntaxRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name, mode, topicSQL string
	}{
		{"default", "", `/a''b\\c\%D`},
		{"no_backslash", "NO_BACKSLASH_ESCAPES", `/a''b\c\%D`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const topic = `/a'b\c\%D`
			sql := "load data infile {'filepath'='recordings/*.mcap','FORMAT'='MCAP','allow_missing'='true'}" +
				" into table `d b`.`t 1` from '" + tc.topicSQL + "', into table t2 from '/camera' (`c c`, END) parallel 'false'"
			stmt, err := ParseOneWithSQLMode(context.Background(), sql, 1, tc.mode)
			require.NoError(t, err)
			load := stmt.(*tree.Load)
			require.Len(t, load.MCAPMappings, 2)
			require.Equal(t, topic, load.MCAPMappings[0].Topic)
			require.Equal(t, "/camera", load.MCAPMappings[1].Topic)
			require.Same(t, load.Table, load.MCAPMappings[0].Table)
			require.Equal(t, tree.IdentifierList{"c c", "end"}, load.MCAPMappings[1].Columns)
			require.Equal(t, tree.TableNames{load.Table, load.MCAPMappings[1].Table}, load.TargetTables())

			opts := []tree.FmtCtxOption{}
			if tc.mode != "" {
				opts = append(opts, tree.WithNoBackslashEscape())
			}
			roundTrip, err := ParseOneWithSQLMode(context.Background(), tree.StringWithOpts(load, dialect.MYSQL, opts...), 1, tc.mode)
			require.NoError(t, err)
			roundTripLoad := roundTrip.(*tree.Load)
			require.Equal(t, load.MCAPMappings, roundTripLoad.MCAPMappings)
			require.Equal(t, load.Param.Option, roundTripLoad.Param.Option)
			require.True(t, roundTripLoad.Param.Strict)
			require.True(t, roundTripLoad.Param.ParallelSpecified)
			require.False(t, roundTripLoad.Param.Parallel)

			create, err := ParseOneWithSQLMode(context.Background(),
				"create external table e(a int) infile {'filepath'='r.mcap','format'='mcap','topic'='"+tc.topicSQL+"'}", 1, tc.mode)
			require.NoError(t, err)
			replayed, err := ParseOneWithSQLMode(context.Background(), tree.StringWithOpts(create, dialect.MYSQL, opts...), 1, tc.mode)
			require.NoError(t, err)
			require.Equal(t, create.(*tree.CreateTable).Param.Option, replayed.(*tree.CreateTable).Param.Option)
		})
	}
}

func TestMCAPSyntaxRejectsTextTails(t *testing.T) {
	const prefix = "load data infile {'filepath'='r.mcap','format'='mcap'} into table t from '/a'"
	for _, tail := range []string{" (@x)", " (t.c)", " ()", " fields terminated by ','", " ignore 1 lines", " set a=1", ", t2 from '/b'", " from '/b'"} {
		t.Run(tail, func(t *testing.T) {
			_, err := ParseOne(context.Background(), prefix+tail, 1)
			require.Error(t, err)
		})
	}
	stmt, err := ParseOne(context.Background(), "load data infile 'r.csv' into table t (a,@x) set b=@x", 1)
	require.NoError(t, err)
	load := stmt.(*tree.Load)
	require.Empty(t, load.MCAPMappings)
	require.Equal(t, tree.TableNames{load.Table}, load.TargetTables())
	require.Len(t, load.Param.Tail.ColumnList, 2)
}
