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

package mysql

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestIndexOptionOpTypeRoundTrip(t *testing.T) {
	for _, sql := range []string{
		`create index ix using hnsw on t(v) op_type "vector_l2_ops" m=4 ef_construction=16 ef_search=16`,
		`create index ix using hnsw on t(v) op_type 'VECTOR_L2SQ_OPS'`,
		`create index ix using hnsw on t(v) op_type 'vector_ip_ops' m=1 ef_construction=1 ef_search=1`,
		`create index ix using hnsw on t(v) op_type 'vector_cosine_ops'`,
		`create table t(id bigint primary key, v vecf32(4), index ix using hnsw(v) op_type 'vector_l2_ops' m=4)`,
		`alter table t add index ix using hnsw(v) op_type 'vector_l2_ops' m=4`,
		`create index ix using ivfflat on t(v) op_type 'vector_l2_ops' lists=2`,
		`create index ix using hnsw on t(v) m=4`,
	} {
		t.Run(sql, func(t *testing.T) {
			for _, opts := range [][]tree.FmtCtxOption{
				nil, {tree.WithQuoteString(true)}, {tree.WithSingleQuoteString()},
			} {
				func() {
					stmt := mustParseStatement(t, context.Background(), sql)
					defer stmt.Free()
					formatted := tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
					reparsed := mustParseStatement(t, context.Background(), formatted)
					defer reparsed.Free()
					require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, opts...))
					if first, ok := stmt.(*tree.CreateIndex); ok {
						require.Equal(t, first.IndexOption, reparsed.(*tree.CreateIndex).IndexOption)
					}
				}()
			}
		})
	}
}

func TestIndexOptionOpTypeEscapesRoundTrip(t *testing.T) {
	// Invalid operators still have to reach semantic validation as one intact
	// string, without quote/backslash drift or extra SQL statements.
	for _, value := range []string{
		"bad'operator", "bad\"operator", `bad\operator`, "bad\noperator",
		`bad\'; drop table t; --`, `bad\_operator`, `bad\%operator`,
	} {
		for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES", "ANSI_QUOTES"} {
			t.Run(fmt.Sprintf("%q/%s", value, mode), func(t *testing.T) {
				option := &tree.IndexOption{AlgoParamVectorOpType: value}
				var opts []tree.FmtCtxOption
				if mode == "NO_BACKSLASH_ESCAPES" {
					opts = append(opts, tree.WithNoBackslashEscape())
				}
				formatted := "create index ix using hnsw on t (v)" + tree.StringWithOpts(option, dialect.MYSQL, opts...)
				stmt, err := ParseOneWithSQLMode(context.Background(), formatted, 1, mode)
				require.NoError(t, err, formatted)
				defer stmt.Free()
				require.Equal(t, value, stmt.(*tree.CreateIndex).IndexOption.AlgoParamVectorOpType)
				require.Equal(t, formatted, tree.StringWithOpts(stmt, dialect.MYSQL, opts...))
			})
		}
	}
}

func TestIndexOptionStringLiteralsRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want string
	}{
		{`create index ix using hnsw on t(v) quantization 'int8'`, "QUANTIZATION 'int8'"},
		{`create index ix using hnsw on t(v) visible quantization 'float16'`, "visible QUANTIZATION 'float16'"},
		{`create index ix using hnsw on t(v) comment 'small model'`, "comment 'small model'"},
		{`create index ix on t(id) comment '模型''s index'`, "comment '模型''s index'"},
		{`alter table t add index ix using ivfflat(v) quantization 'bf16'`, "QUANTIZATION 'bf16'"},
		{`create table t(v vecf32(4), key ix using hnsw(v) comment '中文')`, "comment '中文'"},
		{`create index ix using cagra on t(v) quantization 'F16' distribution_mode 'SINGLE_GPU'`, "DISTRIBUTION_MODE 'SINGLE_GPU'"},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt := mustParseStatement(t, t.Context(), tc.sql)
			defer stmt.Free()
			// Procedure execution and stored routine cloning both reparse this SQL.
			for _, quote := range []tree.FmtCtxOption{tree.WithQuoteString(true), tree.WithSingleQuoteString()} {
				opts := []tree.FmtCtxOption{quote, tree.WithPreserveIndexType()}
				formatted := tree.StringWithOpts(stmt, dialect.MYSQL, opts...)
				require.Contains(t, formatted, tc.want)
				reparsed := mustParseStatement(t, t.Context(), formatted)
				defer reparsed.Free()
				require.Equal(t, formatted, tree.StringWithOpts(reparsed, dialect.MYSQL, opts...))
			}
		})
	}
}

func TestIndexOptionQuotedValuesPreserveBytes(t *testing.T) {
	const value = "中文 'quoted' \\path\nnext"
	option := &tree.IndexOption{Comment: value, Quantization: value, DistributionMode: value}
	for _, mode := range []string{"", "ANSI_QUOTES", "NO_BACKSLASH_ESCAPES"} {
		t.Run(mode, func(t *testing.T) {
			opts := []tree.FmtCtxOption{tree.WithQuoteString(true)}
			if mode == "NO_BACKSLASH_ESCAPES" {
				opts = append(opts, tree.WithNoBackslashEscape())
			}
			sql := "create index ix using cagra on t(v)" + tree.StringWithOpts(option, dialect.MYSQL, opts...)
			stmt, err := ParseOneWithSQLMode(t.Context(), sql, 1, mode)
			require.NoError(t, err)
			defer stmt.Free()
			got := stmt.(*tree.CreateIndex).IndexOption
			require.Equal(t, value, got.Comment)
			require.Equal(t, value, got.Quantization)
			require.Equal(t, value, got.DistributionMode)
		})
	}
}
