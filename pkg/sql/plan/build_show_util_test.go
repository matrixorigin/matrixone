// Copyright 2024 Matrix Origin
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

package plan

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqliceberg "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func Test_buildTestShowCreateTable(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "test1",
			sql: `CREATE TABLE employees (
				id INT NOT NULL,
				fname VARCHAR(30),
				lname VARCHAR(30),
				hired DATE NOT NULL DEFAULT '1970-01-01',
				separated DATE NOT NULL DEFAULT '9999-12-31',
				job_code INT NOT NULL,
				store_id INT NOT NULL
			)`,
			want: "CREATE TABLE `employees` (\n  `id` int NOT NULL,\n  `fname` varchar(30) DEFAULT NULL,\n  `lname` varchar(30) DEFAULT NULL,\n  `hired` date NOT NULL DEFAULT '1970-01-01',\n  `separated` date NOT NULL DEFAULT '9999-12-31',\n  `job_code` int NOT NULL,\n  `store_id` int NOT NULL\n)",
		},
		{
			name: "test2",
			sql: `CREATE TABLE t_time (
				    id INT AUTO_INCREMENT PRIMARY KEY,
				    date_column DATE, 
				    time_column TIME(3),
				    datetime_column DATETIME(6), 
				    timestamp_column TIMESTAMP(6),
				    timestamp_column2 TIMESTAMP
				);`,
			want: "CREATE TABLE `t_time` (\n  `id` int NOT NULL AUTO_INCREMENT,\n  `date_column` date DEFAULT NULL,\n  `time_column` time(3) DEFAULT NULL,\n  `datetime_column` datetime(6) DEFAULT NULL,\n  `timestamp_column` timestamp(6) NULL DEFAULT NULL,\n  `timestamp_column2` timestamp NULL DEFAULT NULL,\n  PRIMARY KEY (`id`)\n)",
		},
		{
			name: "test3",
			sql: `CREATE TABLE t_time (
				id INT AUTO_INCREMENT PRIMARY KEY,
				date_column DATE,
				time_column TIME(3) DEFAULT NULL,
				datetime_column DATETIME(6)  DEFAULT NULL,
				timestamp_column TIMESTAMP(6)  NULL DEFAULT NULL,
				timestamp_column2 TIMESTAMP  NULL DEFAULT NULL
				)`,
			want: "CREATE TABLE `t_time` (\n  `id` int NOT NULL AUTO_INCREMENT,\n  `date_column` date DEFAULT NULL,\n  `time_column` time(3) DEFAULT NULL,\n  `datetime_column` datetime(6) DEFAULT NULL,\n  `timestamp_column` timestamp(6) NULL DEFAULT NULL,\n  `timestamp_column2` timestamp NULL DEFAULT NULL,\n  PRIMARY KEY (`id`)\n)",
		},
		{
			name: "test4",
			sql: `CREATE TABLE t_log (
				LOG_ID bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
				ROUND_ID bigint(20) UNSIGNED NOT NULL,
				USER_ID int(10) UNSIGNED NOT NULL,
				USER_IP int(10) UNSIGNED DEFAULT NULL,
				END_TIME datetime NOT NULL,
				USER_TYPE int(11) DEFAULT NULL,
				APP_ID int(11) DEFAULT NULL,
				PRIMARY KEY (LOG_ID,END_TIME),
				KEY IDX_EndTime (END_TIME),
				KEY IDX_RoundId (ROUND_ID),
				KEY IDX_UserId_EndTime (USER_ID,END_TIME)
				)`,
			want: "CREATE TABLE `t_log` (\n  `LOG_ID` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `ROUND_ID` bigint unsigned NOT NULL,\n  `USER_ID` int unsigned NOT NULL,\n  `USER_IP` int unsigned DEFAULT NULL,\n  `END_TIME` datetime NOT NULL,\n  `USER_TYPE` int DEFAULT NULL,\n  `APP_ID` int DEFAULT NULL,\n  PRIMARY KEY (`LOG_ID`,`END_TIME`),\n  KEY `IDX_EndTime` (`END_TIME`),\n  KEY `IDX_RoundId` (`ROUND_ID`),\n  KEY `IDX_UserId_EndTime` (`USER_ID`,`END_TIME`)\n)",
		},
		{
			name: "test5",
			sql: `CREATE TABLE example_table (
				id INT NOT NULL,
				name VARCHAR(255) NOT NULL DEFAULT 'default_name',
				email VARCHAR(255),
				created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
				updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
				PRIMARY KEY (id),
				UNIQUE KEY uk1 (name),
				UNIQUE KEY uk2 (email)
				);`,
			want: "CREATE TABLE `example_table` (\n  `id` int NOT NULL,\n  `name` varchar(255) NOT NULL DEFAULT 'default_name',\n  `email` varchar(255) DEFAULT NULL,\n  `created_at` timestamp DEFAULT CURRENT_TIMESTAMP(),\n  `updated_at` timestamp DEFAULT CURRENT_TIMESTAMP() ON UPDATE CURRENT_TIMESTAMP(),\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `uk1` (`name`),\n  UNIQUE KEY `uk2` (`email`)\n)",
		},
		{
			name: "test6",
			sql: `create table t (
				a timestamp not null default current_timestamp,
				b timestamp(3) default current_timestamp(3),
				c datetime default current_timestamp,
				d datetime(4) default current_timestamp(4),
				e varchar(20) default 'cUrrent_tImestamp',
				f datetime(2) default current_timestamp(2) on update current_timestamp(2),
				g timestamp(2) default current_timestamp(2) on update current_timestamp(2),
				h date default '2024-01-01'
				)`,
			want: "CREATE TABLE `t` (\n  `a` timestamp NOT NULL DEFAULT current_timestamp(),\n  `b` timestamp(3) DEFAULT current_timestamp(3),\n  `c` datetime DEFAULT current_timestamp(),\n  `d` datetime(4) DEFAULT current_timestamp(4),\n  `e` varchar(20) DEFAULT 'cUrrent_tImestamp',\n  `f` datetime(2) DEFAULT current_timestamp(2) ON UPDATE current_timestamp(2),\n  `g` timestamp(2) DEFAULT current_timestamp(2) ON UPDATE current_timestamp(2),\n  `h` date DEFAULT '2024-01-01'\n)",
		},
		{
			name: "test7",
			sql: `CREATE TABLE src (id bigint NOT NULL,
				json1 json DEFAULT NULL,
				json2 json DEFAULT NULL,
				PRIMARY KEY (id),
				FULLTEXT(json1) WITH PARSER json,
				FULLTEXT(json1,json2) WITH PARSER json)`,
			want: "CREATE TABLE `src` (\n  `id` bigint NOT NULL,\n  `json1` json DEFAULT NULL,\n  `json2` json DEFAULT NULL,\n  PRIMARY KEY (`id`),\n FULLTEXT (`json1`) WITH PARSER json,\n FULLTEXT (`json1`,`json2`) WITH PARSER json\n)",
		},
		{
			name: "test8",
			sql: `CREATE TABLE src (id bigint NOT NULL,
                                json1 json DEFAULT NULL,
                                json2 json DEFAULT NULL,
                                PRIMARY KEY (id),
                                FULLTEXT idx01(json1) WITH PARSER json ASYNC,
                                FULLTEXT idx02(json1,json2) WITH PARSER json)`,
			want: "CREATE TABLE `src` (\n  `id` bigint NOT NULL,\n  `json1` json DEFAULT NULL,\n  `json2` json DEFAULT NULL,\n  PRIMARY KEY (`id`),\n FULLTEXT `idx01`(`json1`) WITH PARSER json ASYNC,\n FULLTEXT `idx02`(`json1`,`json2`) WITH PARSER json\n)",
		},
		{
			name: "array column metadata",
			sql: `CREATE TABLE vec_json_case (
				doc_id BIGINT PRIMARY KEY,
				embedding VECF32(3),
				payload JSON,
				tags ARRAY(VARCHAR(20))
			)`,
			want: "CREATE TABLE `vec_json_case` (\n  `doc_id` bigint NOT NULL,\n  `embedding` vecf32(3) DEFAULT NULL,\n  `payload` json DEFAULT NULL,\n  `tags` array(varchar(20)) DEFAULT NULL,\n  PRIMARY KEY (`doc_id`)\n)",
		},
		{
			name: "expression default preserves string literals",
			sql:  `CREATE TABLE t_expr_default (id INT, c VARCHAR(10) DEFAULT (concat('x','y')), s VARCHAR(10) DEFAULT 'plain')`,
			want: "CREATE TABLE `t_expr_default` (\n  `id` int DEFAULT NULL,\n  `c` varchar(10) DEFAULT (concat('x', 'y')),\n  `s` varchar(10) DEFAULT 'plain'\n)",
		},
		{
			name: "expression default preserves quoted function arguments",
			sql:  `CREATE TABLE t_sequence_default (id BIGINT DEFAULT nextval('seq'), v VARCHAR(20))`,
			want: "CREATE TABLE `t_sequence_default` (\n  `id` bigint DEFAULT nextval('seq'),\n  `v` varchar(20) DEFAULT NULL\n)",
		},
		{
			name: "literal default remains formatted",
			sql:  `CREATE TABLE t_literal_default (id BIGINT DEFAULT 42)`,
			want: "CREATE TABLE `t_literal_default` (\n  `id` bigint DEFAULT 42\n)",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := buildTestShowCreateTable(t, tt.sql)
			if err != nil {
				t.Fatalf("test name:%v, err: %+v, sql=%v", tt.name, err, tt.sql)
			}

			if tt.want != got {
				t.Errorf("buildShow failed. \nExpected/Got:\n%s\n%s", tt.want, got)
			}
		})
	}
}

func Test_buildShowCreateTableSpatialIndex(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE spatial_src (
		id INT NOT NULL,
		g POINT NOT NULL,
		PRIMARY KEY (id)
	)`)
	require.NoError(t, err)

	// A sparse metadata slice must not prevent SHOW CREATE from rendering
	// the valid index entries that follow it.
	tableDef.Indexes = append(tableDef.Indexes, nil, &plan.IndexDef{
		IndexName: "idx_g",
		Parts:     []string{"g"},
		IndexAlgo: catalog.MoIndexRTreeAlgo.ToString(),
		Visible:   true,
	})

	var snapshot *plan.Snapshot
	got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, snapshot, false, nil)
	require.NoError(t, err)
	require.Equal(t, "CREATE TABLE `spatial_src` (\n  `id` int NOT NULL,\n  `g` point NOT NULL,\n  PRIMARY KEY (`id`),\n  SPATIAL KEY `idx_g` (`g`)\n)", got)
}

func TestShowCreateTablePreservesInvisibleIndexes(t *testing.T) {
	got, err := buildTestShowCreateTable(t, `CREATE TABLE invisible_show_src (
		id INT PRIMARY KEY,
		name VARCHAR(191),
		body TEXT,
		KEY idx_name(name) INVISIBLE,
		FULLTEXT KEY idx_body(body) INVISIBLE
	)`)
	require.NoError(t, err)
	require.Contains(t, got, "KEY `idx_name` (`name`) INVISIBLE")
	require.Contains(t, got, "FULLTEXT `idx_body`(`body`) INVISIBLE")
}

func TestShowCreateTableUsesVisibleSystemIndexWithoutCatalogRow(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE legacy_mo_tables (
		id INT PRIMARY KEY,
		rel_logical_id BIGINT,
		UNIQUE KEY idx_rel_logical_id(rel_logical_id)
	)`)
	require.NoError(t, err)
	tableDef.TblId = catalog.MO_TABLES_ID
	tableDef.Indexes[0].Option = nil
	tableDef.Indexes[0].Visible = false

	require.NoError(t, reconcileIndexVisibility(&mock.ctxt, tableDef.TblId, tableDef, nil))
	visible, isSet := catalog.GetIndexVisibility(tableDef.Indexes[0])
	require.True(t, isSet)
	require.True(t, visible)

	got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, got, "UNIQUE KEY `idx_rel_logical_id` (`rel_logical_id`)")
	require.NotContains(t, got, "UNIQUE KEY `idx_rel_logical_id` (`rel_logical_id`) INVISIBLE")
}

func TestShowCreateTablePreservesIndexPrefixLengths(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE prefix_show_src (
		id INT PRIMARY KEY,
		name VARCHAR(191),
		t TEXT,
		b BLOB,
		KEY idx_t(t(100)),
		UNIQUE KEY uq_b(b(20)),
		KEY idx_mix(name, t(30))
	)`)
	require.NoError(t, err)

	var snapshot *plan.Snapshot
	got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, snapshot, false, nil)
	require.NoError(t, err)
	require.Contains(t, got, "KEY `idx_t` (`t`(100))")
	require.Contains(t, got, "UNIQUE KEY `uq_b` (`b`(20))")
	require.Contains(t, got, "KEY `idx_mix` (`name`,`t`(30))")
}

func TestCreateAndAlterCopyTablePreserveIndexVisibility(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE visibility_src (
		id INT PRIMARY KEY,
		a INT,
		b INT,
		KEY idx_default(a),
		KEY idx_visible(a) VISIBLE,
		UNIQUE KEY uq_invisible(b) INVISIBLE
	)`)
	require.NoError(t, err)

	visibility := make(map[string]bool, len(tableDef.Indexes))
	for _, indexDef := range tableDef.Indexes {
		visibility[indexDef.IndexName] = indexDef.Visible
	}
	require.True(t, visibility["idx_default"])
	require.True(t, visibility["idx_visible"])
	require.False(t, visibility["uq_invisible"])

	got, _, err := constructCreateTableSQL(
		&mock.ctxt, tableDef, nil, true, nil, true, nil,
		false, "", nil, nil, nil,
	)
	require.NoError(t, err)
	require.Contains(t, got, "UNIQUE KEY `uq_invisible` (`b`) INVISIBLE")
	require.NotContains(t, got, "KEY `idx_default` (`a`) INVISIBLE")
	require.NotContains(t, got, "KEY `idx_visible` (`a`) INVISIBLE")
}

func TestConstructCreateTableSQLDefaultsAmbiguousIndexVisibilityToVisible(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE legacy_visibility_src (
		id INT PRIMARY KEY,
		a INT,
		KEY idx_a(a)
	)`)
	require.NoError(t, err)
	require.NotEmpty(t, tableDef.Indexes)
	// A formatter caller can have a table ID but still lack ownership of its
	// source catalog (for example, a subscription or dump). It must not issue a
	// local mo_indexes lookup merely because a compiler context was supplied.
	tableDef.TblId = 272466

	// A pre-upgrade default-visible IndexDef has the same false proto3 value as
	// an explicitly invisible index. Public reconstruction callers cannot tell
	// them apart without mo_indexes, so they must retain the legacy visible
	// default instead of emitting INVISIBLE.
	tableDef.Indexes[0].Visible = false
	got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, true, nil)
	require.NoError(t, err)
	require.NotContains(t, got, "INVISIBLE")
}

func TestConstructCreateTableSQLDoesNotMutateIndexComments(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE comment_src (
		id INT PRIMARY KEY,
		KEY idx_id (id)
	)`)
	require.NoError(t, err)
	require.NotEmpty(t, tableDef.Indexes)

	tableDef.Indexes[0].Comment = "O'Reilly"
	first, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	second, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)

	require.Equal(t, first, second)
	require.Equal(t, "O'Reilly", tableDef.Indexes[0].Comment)
	require.Contains(t, first, `COMMENT 'O''Reilly'`)
}

func TestConstructCreateTableSQLRoundTripsIndexCommentEscaping(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	const comment = `index's comment\with unicode 维度`
	// The doubled backslash is the SQL spelling that the MySQL scanner reads as
	// one semantic backslash on the inline CREATE path.
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE comment_roundtrip (
		id INT PRIMARY KEY,
		note VARCHAR(32),
		KEY idx_note(note) COMMENT 'index''s comment\\with unicode 维度'
	)`)
	require.NoError(t, err)
	require.Len(t, tableDef.Indexes, 1)
	require.Equal(t, comment, tableDef.Indexes[0].Comment)

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, showSQL, `COMMENT 'index''s comment\\with unicode 维度'`)

	roundTripped, err := buildTestCreateTableStmt(mock, showSQL)
	require.NoError(t, err)
	require.Len(t, roundTripped.Indexes, 1)
	require.Equal(t, comment, roundTripped.Indexes[0].Comment)
}

func TestShowCreateTableTransportPreservesIndexCommentBackslash(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	const comment = `index's comment\with unicode 维度`
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE show_transport_comment (
		id INT PRIMARY KEY,
		note VARCHAR(32),
		KEY idx_note(note) COMMENT 'index''s comment\\with unicode 维度'
	)`)
	require.NoError(t, err)
	ddl, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)

	statements, err := mysql.Parse(mock.ctxt.GetContext(),
		`SELECT `+sqlquote.String("show_transport_comment")+`, `+sqlquote.String(ddl), 1)
	require.NoError(t, err)
	require.Len(t, statements, 1)
	selectStmt, ok := statements[0].(*tree.Select)
	require.True(t, ok)
	selectClause, ok := selectStmt.Select.(*tree.SelectClause)
	require.True(t, ok)
	require.Len(t, selectClause.Exprs, 2)
	createValue, ok := selectClause.Exprs[1].Expr.(*tree.NumVal)
	require.True(t, ok)
	require.Equal(t, ddl, createValue.String())

	roundTripped, err := buildTestCreateTableStmt(mock, createValue.String())
	require.NoError(t, err)
	require.Len(t, roundTripped.Indexes, 1)
	require.Equal(t, comment, roundTripped.Indexes[0].Comment)
}

func TestShowCreateTableTransportPreservesBackslashControls(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	for _, tc := range []struct {
		name    string
		comment string
	}{
		{name: "before quote", comment: `backslash\"quote`},
		{name: "trailing", comment: `trailing\`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tableDef, err := buildTestCreateTableStmt(mock,
				"CREATE TABLE control_comment (id BIGINT, KEY idx_note(id) COMMENT "+sqlquote.String(tc.comment)+")")
			require.NoError(t, err)
			ddl, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
			require.NoError(t, err)
			statements, err := mysql.Parse(mock.ctxt.GetContext(), "SELECT "+sqlquote.String(ddl), 1)
			require.NoError(t, err)
			selectStmt := statements[0].(*tree.Select)
			selectClause := selectStmt.Select.(*tree.SelectClause)
			value := selectClause.Exprs[0].Expr.(*tree.NumVal)
			require.Equal(t, ddl, value.String())
			roundTripped, err := buildTestCreateTableStmt(mock, value.String())
			require.NoError(t, err)
			require.Len(t, roundTripped.Indexes, 1)
			require.Equal(t, tc.comment, roundTripped.Indexes[0].Comment)
		})
	}
}

func TestAlterAddIndexCommentParserPreservesBackslash(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	statements, err := mysql.Parse(mock.ctxt.GetContext(), `ALTER TABLE comment_roundtrip ADD KEY idx_note(note) COMMENT 'index''s comment\\with unicode 维度'`, 1)
	require.NoError(t, err)
	require.Len(t, statements, 1)

	alter, ok := statements[0].(*tree.AlterTable)
	require.True(t, ok)
	require.Len(t, alter.Options, 1)
	add, ok := alter.Options[0].(*tree.AlterOptionAdd)
	require.True(t, ok)
	index, ok := add.Def.(*tree.Index)
	require.True(t, ok)
	require.Equal(t, `index's comment\with unicode 维度`, index.IndexOption.Comment)
}

func Test_ShowCreateTableUsesIncludedColumnsFromIndexDef(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE vector_src (
		id INT NOT NULL,
		embedding VECF32(3),
		title VARCHAR(20),
		category INT,
		PRIMARY KEY (id)
	)`)
	require.NoError(t, err)

	tableDef.Indexes = append(tableDef.Indexes, &plan.IndexDef{
		IndexName:       "idx_vec",
		Parts:           []string{"embedding"},
		IndexAlgo:       catalog.MoIndexIvfFlatAlgo.ToString(),
		IndexAlgoParams: `{"lists":"2","op_type":"vector_l2_ops"}`,
		IncludedColumns: []string{"title", "category"},
	})

	got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, got, "KEY `idx_vec` USING ivfflat (`embedding`) lists = 2  op_type 'vector_l2_ops'  INCLUDE (`title`, `category`)")
}

func Test_ShowCreateTableQuotesIncludedColumns(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE vector_src_reserved (
		id INT NOT NULL,
		embedding VECF32(3),
		status INT,
		PRIMARY KEY (id)
	)`)
	require.NoError(t, err)

	tableDef.Indexes = append(tableDef.Indexes, &plan.IndexDef{
		IndexName:       "idx_vec_reserved",
		Parts:           []string{"embedding"},
		IndexAlgo:       catalog.MoIndexIvfFlatAlgo.ToString(),
		IndexAlgoParams: `{"lists":"2","op_type":"vector_l2_ops"}`,
		IncludedColumns: []string{"status"},
	})

	got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, got, "INCLUDE (`status`)")
}

func Test_ShowCreateTableRendersApostropheIncludeColumns(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, "CREATE TABLE vector_src_apostrophe (\n\tid INT NOT NULL,\n\tembedding VECF32(3),\n\t`pay'load` INT,\n\tPRIMARY KEY (id)\n)")
	require.NoError(t, err)

	tableDef.Indexes = append(tableDef.Indexes, &plan.IndexDef{
		IndexName:       "idx_vec_apostrophe",
		Parts:           []string{"embedding"},
		IndexAlgo:       catalog.MoIndexIvfFlatAlgo.ToString(),
		IndexAlgoParams: `{"lists":"1","op_type":"vector_l2_ops"}`,
		IncludedColumns: []string{"pay'load"},
	})

	got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	// Apostrophes are ordinary identifier bytes inside backticks; doubling
	// them is string-literal escaping and would replay as `pay''load`.
	require.Contains(t, got, "INCLUDE (`pay'load`)")
	require.NotContains(t, got, "pay''load")
}

func Test_ShowCreateTableRendersApostropheCheckName(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, "CREATE TABLE check_src_apostrophe (\n\tid INT NOT NULL,\n\tv INT,\n\tPRIMARY KEY (id),\n\tCONSTRAINT `c'k` CHECK (v >= 0)\n)")
	require.NoError(t, err)

	got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, got, "CONSTRAINT `c'k` CHECK")
	require.NotContains(t, got, "c''k")
}

func Test_ShowCreateTableRendersSingleIncludeWhenAlgoParamsAlsoCarryIncludeColumns(t *testing.T) {
	for _, tc := range []struct {
		name string
		algo string
	}{
		{name: "cagra", algo: catalog.MoIndexCagraAlgo.ToString()},
		{name: "ivfpq", algo: catalog.MoIndexIvfpqAlgo.ToString()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE vector_src_gpu (
				id INT NOT NULL,
				embedding VECF32(3),
				price INT,
				category BIGINT,
				PRIMARY KEY (id)
			)`)
			require.NoError(t, err)

			tableDef.Indexes = append(tableDef.Indexes, &plan.IndexDef{
				IndexName:       "idx_vec_gpu",
				Parts:           []string{"embedding"},
				IndexAlgo:       tc.algo,
				IndexAlgoParams: `{"op_type":"vector_l2_ops","included_columns":"price,category"}`,
				IncludedColumns: []string{"price", "category"},
			})

			got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
			require.NoError(t, err)
			require.Equal(t, 1, strings.Count(got, "INCLUDE"))
			require.Contains(t, got, "INCLUDE (`price`, `category`)")
		})
	}
}

func Test_ShowCreateTableRendersLegacyAlgoParamsIncludeColumns(t *testing.T) {
	for _, tc := range []struct {
		name string
		algo string
	}{
		{name: "cagra", algo: catalog.MoIndexCagraAlgo.ToString()},
		{name: "ivfpq", algo: catalog.MoIndexIvfpqAlgo.ToString()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			tableDef, err := buildTestCreateTableStmt(mock, `CREATE TABLE vector_src_gpu (
				id INT NOT NULL,
				embedding VECF32(3),
				price INT,
				category BIGINT,
				PRIMARY KEY (id)
			)`)
			require.NoError(t, err)

			tableDef.Indexes = append(tableDef.Indexes, &plan.IndexDef{
				IndexName:       "idx_vec_gpu",
				Parts:           []string{"embedding"},
				IndexAlgo:       tc.algo,
				IndexAlgoParams: `{"op_type":"vector_l2_ops","included_columns":"price,category"}`,
			})

			got, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
			require.NoError(t, err)
			require.Equal(t, 1, strings.Count(got, "INCLUDE"))
			require.Contains(t, got, "INCLUDE (`price`, `category`)")
		})
	}
}

func Test_ShowCreateTableUsesStoredDDLForChecks(t *testing.T) {
	const sql = `CREATE TABLE t_numeric_types (
		id BIGINT NOT NULL AUTO_INCREMENT,
		c_age INT NULL,
		c_score DECIMAL(5,2) NULL,
		PRIMARY KEY (id),
		CONSTRAINT chk_age CHECK (c_age IS NULL OR (c_age >= 0 AND c_age <= 200)),
		CONSTRAINT chk_score CHECK (c_score IS NULL OR (c_score >= 0 AND c_score <= 100))
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`

	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, sql)
	if err != nil {
		t.Fatalf("build create table failed: %+v", err)
	}
	tableDef.Createsql = sql

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	if err != nil {
		t.Fatalf("construct show create failed: %+v", err)
	}
	if !strings.Contains(showSQL, "CONSTRAINT `chk_age` CHECK (`c_age` is null or (`c_age` >= 0 and `c_age` <= 200))") {
		t.Fatalf("expected chk_age check constraint in show create output: %s", showSQL)
	}
	if !strings.Contains(showSQL, "CONSTRAINT `chk_score` CHECK (`c_score` is null or (`c_score` >= 0 and `c_score` <= 100))") {
		t.Fatalf("expected chk_score check constraint in show create output: %s", showSQL)
	}
	if !strings.Contains(showSQL, "PRIMARY KEY (`id`)") {
		t.Fatalf("expected canonical primary key output to be preserved: %s", showSQL)
	}
}

func TestConstructCreateTableSQLUsesStructuredColumnCheck(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(
		mock,
		"create table t(a int constraint positive_a check (a > 0))",
	)
	require.NoError(t, err)
	require.Len(t, tableDef.Checks, 1)
	tableDef.Createsql = "create table t(a int)"

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(
		t,
		showSQL,
		"CONSTRAINT `positive_a` CHECK (`a` > 0)",
	)
}

func TestConstructCreateTableSQLPreservesCheckAcrossSQLModes(t *testing.T) {
	build := func(sql, sqlMode string) *plan.TableDef {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		mock.ctxt.SetSqlModeOverride(sqlMode)
		stmt, err := parsers.ParseOneWithSQLMode(
			context.Background(),
			dialect.MYSQL,
			sql,
			1,
			sqlMode,
		)
		require.NoError(t, err)
		defer stmt.Free()
		built, err := BuildPlan(&mock.ctxt, stmt, false, nil)
		require.NoError(t, err)
		return built.GetDdl().GetCreateTable().GetTableDef()
	}

	testCases := []struct {
		name       string
		sourceMode string
		replayMode string
		createSQL  string
		canonical  string
	}{
		{
			name:       "no backslash escapes to default",
			sourceMode: "NO_BACKSLASH_ESCAPES",
			replayMode: "",
			createSQL:  `create table t(s varchar(10), check (s = 'a\nb'))`,
			canonical:  "cast(0x615c6e62 as varchar)",
		},
		{
			name:       "default to no backslash escapes",
			sourceMode: "",
			replayMode: "NO_BACKSLASH_ESCAPES",
			createSQL:  `create table t(s varchar(10), check (s = 'a\\nb'))`,
			canonical:  "cast(0x615c6e62 as varchar)",
		},
		{
			name:       "binary string keeps introducer",
			sourceMode: "",
			replayMode: "NO_BACKSLASH_ESCAPES",
			createSQL:  `create table t(b varbinary(10), check (b = _binary 'x'))`,
			canonical:  "_binary 0x78",
		},
		{
			name:       "binary string with backslash",
			sourceMode: "NO_BACKSLASH_ESCAPES",
			replayMode: "",
			createSQL:  `create table t(b varbinary(10), check (b = _binary 'x\y'))`,
			canonical:  "_binary 0x785c79",
		},
		{
			name:       "binary hex keeps introducer",
			sourceMode: "",
			replayMode: "NO_BACKSLASH_ESCAPES",
			createSQL:  `create table t(b varbinary(10), check (bit_count(_binary X'3132') > 0))`,
			canonical:  "_binary 0x3132",
		},
		{
			name:       "name const keeps literal contract",
			sourceMode: "NO_BACKSLASH_ESCAPES",
			replayMode: "",
			createSQL:  `create table t(a int, check (name_const('a\b', 1) = 1))`,
			canonical:  "name_const(0x615c62, 1)",
		},
		{
			name:       "name const value from no backslash escapes",
			sourceMode: "NO_BACKSLASH_ESCAPES",
			replayMode: "",
			createSQL:  `create table t(s varchar(10), check (name_const('n', 'a\b') = s))`,
			canonical:  "name_const('n', cast(0x615c62 as varchar))",
		},
		{
			name:       "name const value from default mode",
			sourceMode: "",
			replayMode: "NO_BACKSLASH_ESCAPES",
			createSQL:  `create table t(s varchar(10), check (name_const('n', 'a\\b') = s))`,
			canonical:  "name_const('n', cast(0x615c62 as varchar))",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tableDef := build(tc.createSQL, tc.sourceMode)
			require.Len(t, tableDef.Checks, 1)
			require.Contains(t, tableDef.Checks[0].OriginSql, tc.canonical)

			showSQL, _, err := ConstructCreateTableSQL(nil, tableDef, nil, false, nil)
			require.NoError(t, err)
			require.Contains(t, showSQL, tc.canonical)

			replayedTableDef := build(showSQL, tc.replayMode)
			require.Len(t, replayedTableDef.Checks, 1)
			require.Equal(t, tableDef.Checks[0].OriginSql, replayedTableDef.Checks[0].OriginSql)
			require.Equal(t, tableDef.Checks[0].Check, replayedTableDef.Checks[0].Check)
		})
	}
}

func Test_extractTopLevelCheckDefs(t *testing.T) {
	tableDef := &plan.TableDef{
		TableType: catalog.SystemOrdinaryRel,
		Createsql: "CREATE TABLE t1 (id int, note varchar(20) comment 'constraint check', CONSTRAINT chk_id CHECK(id > 0), CHECK(score>0), CONSTRAINT fk1 FOREIGN KEY (id) REFERENCES t2(id)) ENGINE=InnoDB",
	}

	checks := extractTopLevelCheckDefs(tableDef)
	if len(checks) != 2 {
		t.Fatalf("expected 2 top-level check defs, got %d: %#v", len(checks), checks)
	}
	if checks[0] != "CONSTRAINT chk_id CHECK(id > 0)" {
		t.Fatalf("unexpected first check def: %s", checks[0])
	}
	if checks[1] != "CHECK(score>0)" {
		t.Fatalf("unexpected second check def: %s", checks[1])
	}
}

func TestExtractTopLevelCheckDefsIgnoresCheckPrefixedColumns(t *testing.T) {
	tableDef := &plan.TableDef{Createsql: `CREATE TABLE t_check_cpk (
		run_id varchar(64) not null,
		user_id varchar(128) not null,
		retry_scope varchar(16) not null default 'node',
		checkpoint_version varchar(32) null,
		checkpoint_json longtext null,
		check$point varchar(32) null,
		error_code varchar(128) null,
		constraint chk_scope check (retry_scope in ('node','subtree','siblings')),
		primary key(user_id, run_id)
	)`}
	require.Equal(t,
		[]string{"constraint chk_scope check (retry_scope in ('node','subtree','siblings'))"},
		extractTopLevelCheckDefs(tableDef),
	)
}

func Test_SingleShowCreateTable(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "test7",
			sql: `CREATE TABLE example_table (
				id INT NOT NULL,
				name VARCHAR(255) NOT NULL DEFAULT 'default_name',
				email VARCHAR(255),
				created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
				updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
				PRIMARY KEY (id),
				UNIQUE KEY uk1 (name),
				UNIQUE KEY uk2 (email)
				);`,
			want: "CREATE TABLE `example_table` (\n  `id` int NOT NULL,\n  `name` varchar(255) NOT NULL DEFAULT 'default_name',\n  `email` varchar(255) DEFAULT NULL,\n  `created_at` timestamp DEFAULT CURRENT_TIMESTAMP(),\n  `updated_at` timestamp DEFAULT CURRENT_TIMESTAMP() ON UPDATE CURRENT_TIMESTAMP(),\n  PRIMARY KEY (`id`),\n  UNIQUE KEY `uk1` (`name`),\n  UNIQUE KEY `uk2` (`email`)\n)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := buildTestShowCreateTable(t, tt.sql)
			if err != nil {
				t.Fatalf("test name:%v, err: %+v, sql=%v", tt.name, err, tt.sql)
			}

			if tt.want != got {
				t.Errorf("buildShow failed. \nExpected/Got:\n%s\n%s", tt.want, got)
			}
		})
	}
}

func TestConstructCreateTableSQLPreservesPropertyQuotes(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	const sourceSQL = `create table property_source (id int) properties('key"with''quote\\slash' = 'value"with''quote\\slash')`

	sourceDef, err := buildTestCreateTableStmt(mock, sourceSQL)
	require.NoError(t, err)

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, sourceDef, nil, false, nil)
	require.NoError(t, err)

	replayedDef, err := buildTestCreateTableStmt(mock, showSQL)
	require.NoError(t, err)
	require.Equal(t, map[string]string{
		`key"with'quote\slash`: `value"with'quote\slash`,
	}, tablePropertiesForTest(replayedDef))
}

func TestConstructCreateTableSQLPreservesPropertiesAcrossSQLModes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mode      string
		sourceSQL string
	}{
		{
			name:      "default",
			mode:      "",
			sourceSQL: `create table property_default (id int) properties('key"with''quote\\slash' = 'value"with''quote\\slash')`,
		},
		{
			name:      "no backslash escapes",
			mode:      "NO_BACKSLASH_ESCAPES",
			sourceSQL: `create table property_no_backslash (id int) properties('key"with''quote\slash' = 'value"with''quote\slash')`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.SetSqlModeOverride(tc.mode)
			sourceStmt, err := mysql.ParseOneWithSQLMode(t.Context(), tc.sourceSQL, 1, tc.mode)
			require.NoError(t, err)
			t.Cleanup(sourceStmt.Free)
			sourcePlan, err := BuildPlan(&mock.ctxt, sourceStmt, false, nil)
			require.NoError(t, err)
			sourceDef := sourcePlan.GetDdl().GetCreateTable().GetTableDef()

			showSQL, rewritten, err := ConstructCreateTableSQL(&mock.ctxt, sourceDef, nil, false, nil)
			require.NoError(t, err)
			require.NotNil(t, rewritten)

			replayedStmt, err := mysql.ParseOneWithSQLMode(t.Context(), showSQL, 1, tc.mode)
			require.NoError(t, err, showSQL)
			t.Cleanup(replayedStmt.Free)
			replayedPlan, err := BuildPlan(&mock.ctxt, replayedStmt, false, nil)
			require.NoError(t, err)
			replayedDef := replayedPlan.GetDdl().GetCreateTable().GetTableDef()

			require.Equal(t, tablePropertiesForTest(sourceDef), tablePropertiesForTest(replayedDef))
			internalPlan, err := BuildPlan(&mock.ctxt, rewritten, false, nil)
			require.NoError(t, err)
			require.Equal(t, tablePropertiesForTest(sourceDef), tablePropertiesForTest(internalPlan.GetDdl().GetCreateTable().GetTableDef()))
		})
	}
}

func tablePropertiesForTest(tableDef *plan.TableDef) map[string]string {
	properties := make(map[string]string)
	for _, def := range tableDef.Defs {
		if propertiesDef := def.GetProperties(); propertiesDef != nil {
			for _, property := range propertiesDef.Properties {
				if property.Key != catalog.SystemRelAttr_Comment &&
					property.Key != catalog.SystemRelAttr_Kind &&
					property.Key != catalog.SystemRelAttr_CreateSQL &&
					property.Key != catalog.PropSchemaExtra {
					properties[property.Key] = property.Value
				}
			}
		}
	}
	return properties
}

func buildTestCreateTableStmt(opt Optimizer, sql string) (*TableDef, error) {
	statements, err := mysql.Parse(opt.CurrentContext().GetContext(), sql, 1)
	if err != nil {
		return nil, err
	}
	// this sql always return single statement
	context := opt.CurrentContext()
	ddlPlan, err := BuildPlan(context, statements[0], false, nil)
	//if ddlPlan != nil {
	//	testDeepCopy(ddlPlan)
	//}

	planDdl := ddlPlan.Plan.(*plan.Plan_Ddl)
	definition := planDdl.Ddl.Definition.(*plan.DataDefinition_CreateTable)
	definition.CreateTable.TableDef.TableType = catalog.SystemOrdinaryRel

	return definition.CreateTable.TableDef, err
}

func buildTestShowCreateTable(t testing.TB, sql string) (string, error) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, sql)
	if err != nil {
		return "", err
	}

	var snapshot *plan.Snapshot
	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, snapshot, false, nil)
	if err != nil {
		return "", err
	}
	return showSQL, nil
}

func buildTestShowCreateExternalTable(t *testing.T, tableName string, param *tree.ExternParam) string {
	t.Helper()
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	jsonBytes, err := json.Marshal(param)
	require.NoError(t, err)

	tableDef := &plan.TableDef{
		Name:      tableName,
		TableType: catalog.SystemExternalRel,
		Createsql: string(jsonBytes),
		Cols: []*plan.ColDef{
			{
				Name:    "id",
				Typ:     plan.Type{Id: int32(types.T_int32)},
				Default: &plan.Default{NullAbility: true},
			},
			{
				Name:    "part_id",
				Typ:     plan.Type{Id: int32(types.T_int32)},
				Default: &plan.Default{NullAbility: true},
			},
		},
	}

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	return showSQL
}

func TestShowCreateIcebergExternalTable(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef := &plan.TableDef{
		Name:      "gold_orders",
		TableType: catalog.SystemExternalRel,
		Createsql: sqliceberg.BuildCreateSQLEnvelope(model.TableMapping{
			Namespace:  "sales",
			TableName:  "orders",
			DefaultRef: model.DefaultRefMain,
			ReadMode:   model.ReadModeAppendOnly,
			WriteMode:  model.WriteModeReadOnly,
		}, "ksa_gold"),
		Cols: []*plan.ColDef{
			{
				Name:    "id",
				Typ:     plan.Type{Id: int32(types.T_int32)},
				Default: &plan.Default{NullAbility: true},
			},
		},
	}

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Equal(t, "CREATE EXTERNAL TABLE `gold_orders` (\n  `id` int DEFAULT NULL\n) ENGINE = ICEBERG WITH (\"catalog\" = 'ksa_gold', \"namespace\" = 'sales', \"table\" = 'orders', \"ref\" = 'main', \"read_mode\" = 'append_only', \"write_mode\" = 'read_only')", showSQL)
}

func TestShowCreateMongoDBExternalTable(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef := &plan.TableDef{
		Name:        "events",
		TableType:   catalog.SystemExternalRel,
		FeatureFlag: features.MongoDBExternal,
		Createsql: sqlmongodb.BuildCreateSQLEnvelope(sqlmongodb.TableMapping{
			Connection:     "telemetry_source",
			Database:       "telemetry",
			Collection:     "measurements",
			SchemaMode:     sqlmongodb.SchemaExplicit,
			Conversion:     sqlmongodb.ConversionStrict,
			MaxParallelism: 1,
			Columns: []sqlmongodb.ColumnMapping{
				{Name: "device_id", Path: "metadata.device_id", TypeID: int32(types.T_varchar), Conversion: sqlmongodb.ConversionStrict},
				{Name: "measurement", Path: "reading.measurement", TypeID: int32(types.T_float64), Conversion: sqlmongodb.ConversionTryNull},
			},
		}),
		Cols: []*plan.ColDef{
			{
				Name:       "device_id",
				OriginName: "DeviceID",
				Typ:        plan.Type{Id: int32(types.T_varchar), Width: 64},
				Default:    &plan.Default{NullAbility: true},
			},
			{
				Name:    "measurement",
				Typ:     plan.Type{Id: int32(types.T_float64)},
				Default: &plan.Default{NullAbility: true},
			},
		},
	}

	showSQL, stmt, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.NotNil(t, stmt)
	require.Equal(t, "CREATE EXTERNAL TABLE `events` (\n  `DeviceID` varchar(64) COLLATE utf8mb4_bin DEFAULT NULL MONGODB_PATH 'metadata.device_id' MONGODB_CONVERT 'strict',\n  `measurement` double DEFAULT NULL MONGODB_PATH 'reading.measurement' MONGODB_CONVERT 'try_null'\n) ENGINE = MONGODB WITH (\"connection\" = 'telemetry_source', \"database\" = 'telemetry', \"collection\" = 'measurements', \"schema_mode\" = 'explicit', \"conversion_mode\" = 'strict', \"max_parallelism\" = '1')", showSQL)
	require.NotContains(t, strings.ToLower(showSQL), "credential")
	require.NotContains(t, strings.ToLower(showSQL), "password")
}

func TestShowCreateLegacyExternalTablesIgnoreIcebergEnvelope(t *testing.T) {
	tests := []struct {
		name   string
		format string
		option []string
	}{
		{name: "csv", format: tree.CSV, option: []string{"format", tree.CSV}},
		{name: "jsonline", format: tree.JSONLINE, option: []string{"format", tree.JSONLINE, "jsondata", "object"}},
		{name: "parquet", format: tree.PARQUET, option: []string{"format", tree.PARQUET}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := buildTestShowCreateExternalTable(t, "legacy_"+tt.name, &tree.ExternParam{
				ExParamConst: tree.ExParamConst{
					ScanType: tree.INFILE,
					Filepath: "/data/legacy/*." + tt.name,
					Format:   tt.format,
					Option:   tt.option,
				},
			})
			require.Contains(t, got, "CREATE EXTERNAL TABLE `legacy_"+tt.name+"`")
			require.Contains(t, got, "'FORMAT'='"+tt.format+"'")
			require.NotContains(t, got, "ENGINE = ICEBERG")
			require.NotContains(t, got, sqliceberg.CreateSQLEnvelopePrefix)
		})
	}
}

func TestShowCreateHiveExternalTableKeepsFilepath(t *testing.T) {
	got := buildTestShowCreateExternalTable(t, "test_show_ddl", &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.INFILE,
			Option: []string{
				"filepath", "/data/test/",
				"format", "parquet",
				"hive_partitioning", "true",
				"hive_partition_columns", "part_id",
			},
		},
	})
	require.Contains(t, got, "CREATE EXTERNAL TABLE `test_show_ddl`")
	require.Contains(t, got, "'FILEPATH'='/data/test/'")
	require.Contains(t, got, "'FORMAT'='parquet'")
	require.Contains(t, got, "'HIVE_PARTITIONING'='true'")
	require.Contains(t, got, "'HIVE_PARTITION_COLUMNS'='part_id'")
}

func TestShowCreateS3HiveExternalTableUsesS3Options(t *testing.T) {
	got := buildTestShowCreateExternalTable(t, "test_show_ddl_s3", &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.S3,
			Option: []string{
				"endpoint", "http://minio.local",
				"access_key_id", "AK",
				"secret_access_key", "SK",
				"bucket", "my-bucket",
				"filepath", "data/test/",
				"region", "us-east-1",
				"provider", "minio",
				"format", "parquet",
				"hive_partitioning", "true",
				"hive_partition_columns", "part_id",
			},
		},
	})
	require.Contains(t, got, " URL s3option{")
	require.Contains(t, got, "'endpoint'='http://minio.local'")
	require.Contains(t, got, "'access_key_id'='******'")
	require.Contains(t, got, "'secret_access_key'='******'")
	require.Contains(t, got, "'bucket'='my-bucket'")
	require.Contains(t, got, "'filepath'='data/test/'")
	require.Contains(t, got, "'region'='us-east-1'")
	require.Contains(t, got, "'provider'='minio'")
	require.Contains(t, got, "'format'='parquet'")
	require.Contains(t, got, "'hive_partitioning'='true'")
	require.Contains(t, got, "'hive_partition_columns'='part_id'")
	require.NotContains(t, got, " INFILE{")
}

func TestFormatColTypeGeometrySubtype(t *testing.T) {
	// Subtype lives in Scale, SRID in Width (srid+1 when defined).
	require.Equal(t, "POINT", FormatColType(plan.Type{
		Id:    int32(types.T_geometry),
		Scale: int32(geometrySubtypeEnum("POINT")),
	}))

	require.Equal(t, "GEOMETRY", FormatColType(plan.Type{
		Id: int32(types.T_geometry),
	}))

	require.Equal(t, "POINT SRID 4326", FormatColType(plan.Type{
		Id:    int32(types.T_geometry),
		Scale: int32(geometrySubtypeEnum("POINT")),
		Width: encodeGeometrySRIDWidth(4326, true),
	}))

	require.Equal(t, "GEOMETRY SRID 0", FormatColType(plan.Type{
		Id:    int32(types.T_geometry),
		Width: encodeGeometrySRIDWidth(0, true),
	}))

	// GEOMETRY32 family renders with the "32" suffix.
	require.Equal(t, "GEOMETRY32", FormatColType(plan.Type{
		Id: int32(types.T_geometry32),
	}))
	require.Equal(t, "POINT32", FormatColType(plan.Type{
		Id:    int32(types.T_geometry32),
		Scale: int32(geometrySubtypeEnum("POINT")),
	}))
}

func TestFormatColTypeMediumInt(t *testing.T) {
	require.Equal(t, "MEDIUMINT", FormatColType(plan.Type{Id: int32(types.T_int32), Width: 24}))
	require.Equal(t, "MEDIUMINT UNSIGNED", FormatColType(plan.Type{Id: int32(types.T_uint32), Width: 24}))
	// The parser's display width for INT(24) is not the MEDIUMINT bit width.
	require.Equal(t, "INT", FormatColType(plan.Type{Id: int32(types.T_int32), Width: 32}))
}

func TestFormatColTypeTinyText(t *testing.T) {
	for _, tc := range []struct {
		width int32
		want  string
	}{
		{types.MaxTinyTextLen, "TINYTEXT"},
		{types.MaxMediumTextLen, "MEDIUMTEXT"},
		{types.MaxLongTextLen, "LONGTEXT"},
		{0, "TEXT"},
	} {
		require.Equal(t, tc.want, FormatColType(plan.Type{
			Id:    int32(types.T_text),
			Width: tc.width,
		}))
	}
}

func TestFormatColTypeBlobFamily(t *testing.T) {
	for _, tc := range []struct {
		width int32
		want  string
	}{
		{types.MaxTinyTextLen, "TINYBLOB"},
		{1, "TINYBLOB"},
		{types.MaxTinyTextLen + 1, "BLOB"},
		{types.MaxStringSize, "BLOB"},
		{types.MaxStringSize + 1, "MEDIUMBLOB"},
		{types.MaxMediumTextLen, "MEDIUMBLOB"},
		{types.MaxMediumTextLen + 1, "LONGBLOB"},
		{types.MaxLongTextLen, "LONGBLOB"},
		{0, "LONGBLOB"},
	} {
		require.Equal(t, tc.want, FormatColType(plan.Type{
			Id:    int32(types.T_blob),
			Width: tc.width,
		}))
	}
}

func TestFormatColTypeArrayMetadata(t *testing.T) {
	require.Equal(t, "ARRAY(varchar(20))", FormatColType(plan.Type{
		Id:         int32(types.T_json),
		Enumvalues: "array(varchar(20))",
	}))
}

func TestFormatColTypeVector(t *testing.T) {
	// Every vector type must round-trip its dimension in SHOW CREATE, not just
	// f32/f64 (the narrow types were previously missing the (N) suffix).
	require.Equal(t, "VECF32(3)", FormatColType(plan.Type{Id: int32(types.T_array_float32), Width: 3}))
	require.Equal(t, "VECF64(3)", FormatColType(plan.Type{Id: int32(types.T_array_float64), Width: 3}))
	require.Equal(t, "VECBF16(3)", FormatColType(plan.Type{Id: int32(types.T_array_bf16), Width: 3}))
	require.Equal(t, "VECF16(3)", FormatColType(plan.Type{Id: int32(types.T_array_float16), Width: 3}))
	require.Equal(t, "VECINT8(3)", FormatColType(plan.Type{Id: int32(types.T_array_int8), Width: 3}))
	require.Equal(t, "VECUINT8(3)", FormatColType(plan.Type{Id: int32(types.T_array_uint8), Width: 3}))
	require.Equal(t, "VECF8(3)", FormatColType(plan.Type{Id: int32(types.T_array_float8), Width: 3}))
	require.Equal(t, "VECF4(1024)", FormatColType(plan.Type{Id: int32(types.T_array_float4), Width: 1024}))
}

// TestShowCreateExternalWriteFilePattern ensures SHOW CREATE TABLE formatting
// keeps WRITE_FILE_PATTERN for writable external tables, in both the INFILE
// and the URL s3option forms; without it the recreated table silently degrades
// to read-only.
func TestShowCreateExternalWriteFilePattern(t *testing.T) {
	pattern := "stage://s/part-%U.csv"

	// INFILE{...} form (ScanType != S3). Writable tables must be recreatable
	// from the emitted DDL: the read FILEPATH is preserved (not masked) and
	// empty optional keys are omitted (the read-side validator rejects
	// 'JSONDATA'='').
	p := &tree.ExternParam{ExParamConst: tree.ExParamConst{
		Format:   tree.CSV,
		Filepath: "stage://s/part-*.csv",
		Option:   []string{"format", "csv", "write_file_pattern", pattern},
	}}
	out := formatInfileExternalOptionsForShowCreate(p, "")
	require.Contains(t, out, "'WRITE_FILE_PATTERN'='"+pattern+"'")
	require.Contains(t, out, "'FILEPATH'='stage://s/part-*.csv'")
	require.NotContains(t, out, "JSONDATA")
	require.NotContains(t, out, "''")

	// Read-only table (#31261): FILEPATH is preserved so the replayed DDL
	// stays readable; empty optional keys are omitted like in the writable
	// form; no WRITE_FILE_PATTERN key leaks in.
	ro := &tree.ExternParam{ExParamConst: tree.ExParamConst{
		Format:   tree.CSV,
		Filepath: "/local/path.csv",
		Option:   []string{"format", "csv"},
	}}
	roOut := formatInfileExternalOptionsForShowCreate(ro, "")
	require.NotContains(t, roOut, "WRITE_FILE_PATTERN")
	require.Contains(t, roOut, "'FILEPATH'='/local/path.csv'")
	require.NotContains(t, roOut, "'FILEPATH'=''")
	require.NotContains(t, roOut, "JSONDATA")
	require.NotContains(t, roOut, "COMPRESSION")

	// URL s3option{...} form.
	s3 := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.S3,
			Format:   tree.CSV,
			Option:   []string{"format", "csv", "write_file_pattern", pattern},
		},
		ExParam: tree.ExParam{S3Param: &tree.S3Parameter{Bucket: "b"}},
	}
	out = formatS3ExternalOptionsForShowCreate(s3, "")
	require.Contains(t, out, "'write_file_pattern'='"+pattern+"'")
}

func TestConstructCreateTableSQLPreservesExternalOptionsAcrossSQLModes(t *testing.T) {
	const (
		filepath = "stage://s\\dir\\part-*.csv"
		pattern  = "stage://s\\dir\\part-\\U.csv"
	)

	for _, tc := range []struct {
		name    string
		sqlMode string
	}{
		{name: "default"},
		{name: "no backslash escapes", sqlMode: "NO_BACKSLASH_ESCAPES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.SetSqlModeOverride(tc.sqlMode)
			param := &tree.ExternParam{ExParamConst: tree.ExParamConst{
				ScanType: tree.INFILE,
				Filepath: filepath,
				Format:   tree.CSV,
				Option: []string{
					"filepath", filepath,
					"format", tree.CSV,
					"write_file_pattern", pattern,
				},
			}}
			createSQL, err := json.Marshal(param)
			require.NoError(t, err)
			tableDef := &plan.TableDef{
				Name:      "external_options_" + strings.ReplaceAll(tc.name, " ", "_"),
				TableType: catalog.SystemExternalRel,
				Createsql: string(createSQL),
				Cols: []*plan.ColDef{{
					Name:    "id",
					Typ:     plan.Type{Id: int32(types.T_int32)},
					Default: &plan.Default{NullAbility: true},
				}},
			}

			showSQL, rewritten, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
			require.NoError(t, err)
			require.NotNil(t, rewritten)
			t.Cleanup(rewritten.Free)

			replayedStmt, err := mysql.ParseOneWithSQLMode(t.Context(), showSQL, 1, tc.sqlMode)
			require.NoError(t, err, showSQL)
			t.Cleanup(replayedStmt.Free)
			replayed := replayedStmt.(*tree.CreateTable)
			requireExternalOptionEqual(t, replayed.Param, "filepath", filepath)
			requireExternalOptionEqual(t, replayed.Param, "write_file_pattern", pattern)

			internal := rewritten.(*tree.CreateTable)
			requireExternalOptionEqual(t, internal.Param, "filepath", filepath)
			requireExternalOptionEqual(t, internal.Param, "write_file_pattern", pattern)
		})
	}
}

func requireExternalOptionEqual(t *testing.T, param *tree.ExternParam, key, want string) {
	t.Helper()
	for i := 0; i+1 < len(param.Option); i += 2 {
		if strings.EqualFold(param.Option[i], key) {
			require.Equal(t, want, param.Option[i+1])
			return
		}
	}
	require.Failf(t, "missing external option", "option %q not found in %#v", key, param.Option)
}

func TestConstructCreateTableSQLPreservesS3OptionsAcrossSQLModes(t *testing.T) {
	const filepath = "stage://s\\dir\\part-*.csv"

	for _, tc := range []struct {
		name    string
		sqlMode string
	}{
		{name: "default"},
		{name: "no backslash escapes", sqlMode: "NO_BACKSLASH_ESCAPES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.SetSqlModeOverride(tc.sqlMode)
			param := &tree.ExternParam{ExParamConst: tree.ExParamConst{
				ScanType: tree.S3,
				Filepath: filepath,
				Format:   tree.CSV,
				Option:   []string{"filepath", filepath, "format", tree.CSV},
			}}
			createSQL, err := json.Marshal(param)
			require.NoError(t, err)
			tableDef := &plan.TableDef{
				Name:      "s3_options_" + strings.ReplaceAll(tc.name, " ", "_"),
				TableType: catalog.SystemExternalRel,
				Createsql: string(createSQL),
				Cols: []*plan.ColDef{{
					Name:    "id",
					Typ:     plan.Type{Id: int32(types.T_int32)},
					Default: &plan.Default{NullAbility: true},
				}},
			}

			showSQL, rewritten, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
			require.NoError(t, err)
			require.NotNil(t, rewritten)
			t.Cleanup(rewritten.Free)

			replayedStmt, err := mysql.ParseOneWithSQLMode(t.Context(), showSQL, 1, tc.sqlMode)
			require.NoError(t, err, showSQL)
			t.Cleanup(replayedStmt.Free)
			replayed := replayedStmt.(*tree.CreateTable)
			requireExternalOptionEqual(t, replayed.Param, "filepath", filepath)

			internal := rewritten.(*tree.CreateTable)
			requireExternalOptionEqual(t, internal.Param, "filepath", filepath)
		})
	}
}

func TestConstructCreateTableSQLPreservesMongoOptionsAcrossSQLModes(t *testing.T) {
	const (
		connection = "source\\primary"
		path       = "metadata\\segment"
	)

	for _, tc := range []struct {
		name    string
		sqlMode string
	}{
		{name: "default"},
		{name: "no backslash escapes", sqlMode: "NO_BACKSLASH_ESCAPES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.SetSqlModeOverride(tc.sqlMode)
			createSQL := sqlmongodb.BuildCreateSQLEnvelope(sqlmongodb.TableMapping{
				Connection:     connection,
				Database:       "telemetry\\db",
				Collection:     "measurements\\collection",
				SchemaMode:     sqlmongodb.SchemaExplicit,
				Conversion:     sqlmongodb.ConversionStrict,
				MaxParallelism: 1,
				Columns: []sqlmongodb.ColumnMapping{{
					Name:       "device_id",
					Path:       path,
					TypeID:     int32(types.T_varchar),
					Conversion: sqlmongodb.ConversionStrict,
				}},
			})
			tableDef := &plan.TableDef{
				Name:        "mongo_options_" + strings.ReplaceAll(tc.name, " ", "_"),
				TableType:   catalog.SystemExternalRel,
				FeatureFlag: features.MongoDBExternal,
				Createsql:   createSQL,
				Cols: []*plan.ColDef{{
					Name:    "device_id",
					Typ:     plan.Type{Id: int32(types.T_varchar), Width: 64},
					Default: &plan.Default{NullAbility: true},
				}},
			}

			showSQL, rewritten, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
			require.NoError(t, err)
			require.NotNil(t, rewritten)
			t.Cleanup(rewritten.Free)

			replayedStmt, err := mysql.ParseOneWithSQLMode(t.Context(), showSQL, 1, tc.sqlMode)
			require.NoError(t, err, showSQL)
			t.Cleanup(replayedStmt.Free)
			replayed := replayedStmt.(*tree.CreateTable)
			requireMongoOptionEqual(t, replayed.MongoDBParam, "connection", connection)
			requireMongoColumnPathEqual(t, replayed, path)

			internal := rewritten.(*tree.CreateTable)
			requireMongoOptionEqual(t, internal.MongoDBParam, "connection", connection)
			requireMongoColumnPathEqual(t, internal, path)
		})
	}
}

func requireMongoOptionEqual(t *testing.T, param *tree.MongoDBTableParam, key, want string) {
	t.Helper()
	for _, option := range param.Options {
		if strings.EqualFold(string(option.Key), key) {
			require.Equal(t, want, option.Val)
			return
		}
	}
	require.Failf(t, "missing MongoDB option", "option %q not found in %#v", key, param.Options)
}

func requireMongoColumnPathEqual(t *testing.T, stmt *tree.CreateTable, want string) {
	t.Helper()
	for _, def := range stmt.Defs {
		column, ok := def.(*tree.ColumnTableDef)
		if !ok {
			continue
		}
		for _, attribute := range column.Attributes {
			if path, ok := attribute.(*tree.AttributeMongoDBPath); ok {
				require.Equal(t, want, path.Path)
				return
			}
		}
	}
	require.Failf(t, "missing MongoDB column mapping", "path %q not found in %#v", want, stmt.Defs)
}

func TestConstructCreateTableSQLPreservesIcebergOptionsAcrossSQLModes(t *testing.T) {
	const catalogName = "catalog\\primary"

	for _, tc := range []struct {
		name    string
		sqlMode string
	}{
		{name: "default"},
		{name: "no backslash escapes", sqlMode: "NO_BACKSLASH_ESCAPES"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.SetSqlModeOverride(tc.sqlMode)
			tableDef := &plan.TableDef{
				Name:      "iceberg_options_" + strings.ReplaceAll(tc.name, " ", "_"),
				TableType: catalog.SystemExternalRel,
				Createsql: sqliceberg.BuildCreateSQLEnvelope(model.TableMapping{
					Namespace:  "sales\\region",
					TableName:  "orders\\current",
					DefaultRef: model.DefaultRefMain,
					ReadMode:   model.ReadModeAppendOnly,
					WriteMode:  model.WriteModeReadOnly,
				}, catalogName),
				Cols: []*plan.ColDef{{
					Name:    "id",
					Typ:     plan.Type{Id: int32(types.T_int32)},
					Default: &plan.Default{NullAbility: true},
				}},
			}

			showSQL, rewritten, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
			require.NoError(t, err)
			require.NotNil(t, rewritten)
			t.Cleanup(rewritten.Free)

			replayedStmt, err := mysql.ParseOneWithSQLMode(t.Context(), showSQL, 1, tc.sqlMode)
			require.NoError(t, err, showSQL)
			t.Cleanup(replayedStmt.Free)
			replayed := replayedStmt.(*tree.CreateTable)
			requireIcebergOptionEqual(t, replayed.IcebergParam, "catalog", catalogName)

			internal := rewritten.(*tree.CreateTable)
			requireIcebergOptionEqual(t, internal.IcebergParam, "catalog", catalogName)
		})
	}
}

func requireIcebergOptionEqual(t *testing.T, param *tree.IcebergTableParam, key, want string) {
	t.Helper()
	for _, option := range param.Options {
		if strings.EqualFold(string(option.Key), key) {
			require.Equal(t, want, option.Val)
			return
		}
	}
	require.Failf(t, "missing Iceberg option", "option %q not found in %#v", key, param.Options)
}

// TestShowCreateExternalCommentRoundTrip: the CSV reader skips lines whose raw
// prefix matches the COMMENT marker, so SHOW CREATE must round-trip it for
// read-only external tables (writable tables reject a non-empty marker, so they
// never carry one). Omitted entirely when unset.
func TestShowCreateExternalCommentRoundTrip(t *testing.T) {
	// INFILE read-only table with a comment marker
	ro := &tree.ExternParam{ExParamConst: tree.ExParamConst{
		Format:   tree.CSV,
		Filepath: "/local/path.csv",
		Option:   []string{"format", "csv", "comment", "#"},
	}}
	out := formatInfileExternalOptionsForShowCreate(ro, "")
	require.Contains(t, out, "'COMMENT'='#'")

	// no comment option => no COMMENT key
	noComment := &tree.ExternParam{ExParamConst: tree.ExParamConst{
		Format:   tree.CSV,
		Filepath: "/local/path.csv",
		Option:   []string{"format", "csv"},
	}}
	require.NotContains(t, formatInfileExternalOptionsForShowCreate(noComment, ""), "COMMENT")

	// S3 read-only table with a comment marker
	s3 := &tree.ExternParam{
		ExParamConst: tree.ExParamConst{
			ScanType: tree.S3,
			Format:   tree.CSV,
			Option:   []string{"format", "csv", "comment", "REM"},
		},
		ExParam: tree.ExParam{S3Param: &tree.S3Parameter{Bucket: "b"}},
	}
	require.Contains(t, formatS3ExternalOptionsForShowCreate(s3, ""), "'comment'='REM'")
}

// TestFormatStrInSingleQuotes: FIELDS/LINES values emitted by SHOW CREATE must
// be valid inside single-quoted SQL literals (a custom LINES TERMINATED BY
// used to render as the Go struct '&{#EOL#}', and a single-quote enclosure as
// an unescaped single quote).
func TestFormatStrInSingleQuotes(t *testing.T) {
	require.Equal(t, "#EOL#", formatStrInSingleQuotes("#EOL#"))
	require.Equal(t, `a''b`, formatStrInSingleQuotes("a'b"))
	require.Equal(t, `a\\b`, formatStrInSingleQuotes(`a\b`))
	require.Equal(t, `\\''`, formatStrInSingleQuotes(`\'`))
}

// TestFormatLinesTerminatedBy: SHOW CREATE must keep \n and \r\n distinct so a
// CRLF writable external table recreates as CRLF (not silently downgraded to
// LF). The generated source is formatted for the parser mode that replays it.
func TestFormatLinesTerminatedBy(t *testing.T) {
	require.Equal(t, `\n`, formatLinesTerminatedBy("\n", ""))
	require.Equal(t, `\r\n`, formatLinesTerminatedBy("\r\n", ""))
	require.NotEqual(t, formatLinesTerminatedBy("\n", ""), formatLinesTerminatedBy("\r\n", ""))
	require.Equal(t, "#EOL#", formatLinesTerminatedBy("#EOL#", ""))
	require.Equal(t, "\n", formatLinesTerminatedBy("\n", "NO_BACKSLASH_ESCAPES"))
	require.Equal(t, "\r\n", formatLinesTerminatedBy("\r\n", "NO_BACKSLASH_ESCAPES"))
}

func TestConstructCreateTableSQLPreservesExternalLineTerminators(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
	}{
		{name: "lf", value: "\n"},
		{name: "crlf", value: "\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			param := &tree.ExternParam{ExParamConst: tree.ExParamConst{
				ScanType: tree.INFILE,
				Option:   []string{"filepath", "/data/source.csv", "format", tree.CSV},
				Tail: &tree.TailParameter{Lines: &tree.Lines{
					TerminatedBy: &tree.Terminated{Value: tc.value},
				}},
			}}
			createSQL, err := json.Marshal(param)
			require.NoError(t, err)
			tableDef := &plan.TableDef{
				Name:      "line_terminator_" + tc.name,
				TableType: catalog.SystemExternalRel,
				Createsql: string(createSQL),
				Cols: []*plan.ColDef{{
					Name:    "id",
					Typ:     plan.Type{Id: int32(types.T_int32)},
					Default: &plan.Default{NullAbility: true},
				}},
			}

			showSQL, rewritten, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
			require.NoError(t, err)
			require.NotNil(t, rewritten)

			replay, err := mysql.ParseOneWithSQLMode(t.Context(), showSQL, 1, "")
			require.NoError(t, err, showSQL)
			t.Cleanup(replay.Free)
			replayed, ok := replay.(*tree.CreateTable)
			require.True(t, ok)
			require.Equal(t, tc.value, replayed.Param.Tail.Lines.TerminatedBy.Value)

			internal, ok := rewritten.(*tree.CreateTable)
			require.True(t, ok)
			require.Equal(t, tc.value, internal.Param.Tail.Lines.TerminatedBy.Value)
		})
	}
}

func TestShowCreatePreservesTextCollationMetadata(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock, `create table collated_show(
		bin_text varchar(10),
		general_text varchar(10) collate utf8mb4_general_ci,
		packed varchar(10)
	) collate utf8mb4_bin`)
	require.NoError(t, err)
	FindColumn(tableDef.Cols, "packed").Typ.Charset = uint32(types.CharsetBinary)

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, showSQL, "`bin_text` varchar(10) COLLATE utf8mb4_bin")
	require.Contains(t, showSQL, "`general_text` varchar(10) COLLATE utf8mb4_general_ci")
	require.Contains(t, showSQL, "`packed` varchar(10) COLLATE binary")
	require.Contains(t, showSQL, ") COLLATE=utf8mb4_bin")
}

func TestShowCreateSerializesGeneralCIDefault(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	mock.ctxt.ResolveVariableFunc = func(name string, isSystem, isGlobal bool) (interface{}, error) {
		if name == "collation_server" && isSystem && !isGlobal {
			return "utf8mb4_bin", nil
		}
		return nil, nil
	}
	tableDef, err := buildTestCreateTableStmt(mock,
		"create table general_show(v varchar(10)) collate utf8mb4_general_ci")
	require.NoError(t, err)

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, showSQL, ") COLLATE=utf8mb4_general_ci")
}

func TestCreateSQLWithoutContextSerializesGeneralCIDefault(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock,
		"create table general_replay(v varchar(10)) collate utf8mb4_general_ci")
	require.NoError(t, err)

	createSQL, _, err := ConstructCreateTableSQL(nil, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, createSQL, ") COLLATE=utf8mb4_general_ci")
}

func TestShowCreateKeepsLegacyDefaultOutputStable(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock,
		"create table legacy_show(general_text varchar(10))")
	require.NoError(t, err)
	tableDef.DefaultCharset = uint32(types.CharsetLegacy)

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, showSQL, "`general_text` varchar(10) DEFAULT NULL")
	require.NotContains(t, showSQL, "COLLATE")
}

func TestShowCreateRoundTripsMigratedGeneralCIColumnWithLegacyDefault(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	mock.ctxt.ResolveVariableFunc = func(name string, isSystem, isGlobal bool) (interface{}, error) {
		if name == "collation_server" && isSystem && !isGlobal {
			return "utf8mb4_bin", nil
		}
		return nil, nil
	}
	tableDef, err := buildTestCreateTableStmt(mock,
		"create table legacy_show(general_text varchar(10)) collate utf8mb4_general_ci")
	require.NoError(t, err)
	tableDef.DefaultCharset = uint32(types.CharsetLegacy)
	require.Equal(t, uint32(types.CharsetUTF8), FindColumn(tableDef.Cols, "general_text").Typ.Charset)

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, showSQL, ") COLLATE=utf8mb4_general_ci")

	roundTripped, err := buildTestCreateTableStmt(mock, showSQL)
	require.NoError(t, err)
	require.Equal(t, uint32(types.CharsetUTF8), roundTripped.DefaultCharset)
	require.Equal(t, uint32(types.CharsetUTF8), FindColumn(roundTripped.Cols, "general_text").Typ.Charset)
}

func TestShowCreateDistinguishesMixedLegacyAndGeneralCIColumns(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock,
		"create table legacy_show(legacy_text varchar(10), general_text varchar(10))")
	require.NoError(t, err)
	tableDef.DefaultCharset = uint32(types.CharsetLegacy)
	FindColumn(tableDef.Cols, "legacy_text").Typ.Charset = uint32(types.CharsetLegacy)

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, showSQL, "`legacy_text` varchar(10) DEFAULT NULL")
	require.Contains(t, showSQL,
		"`general_text` varchar(10) COLLATE utf8mb4_general_ci DEFAULT NULL")
	require.Contains(t, showSQL, ") COLLATE=utf8mb4_bin")

	roundTripped, err := buildTestCreateTableStmt(mock, showSQL)
	require.NoError(t, err)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), roundTripped.DefaultCharset)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin),
		FindColumn(roundTripped.Cols, "legacy_text").Typ.Charset)
	require.Equal(t, uint32(types.CharsetUTF8),
		FindColumn(roundTripped.Cols, "general_text").Typ.Charset)
	require.Equal(t, "B", textMinForShowCreateTest(t,
		FindColumn(roundTripped.Cols, "legacy_text").Typ))
	require.Equal(t, "a", textMinForShowCreateTest(t,
		FindColumn(roundTripped.Cols, "general_text").Typ))
}

func TestShowCreateRoundTripsFullyLegacyBytewiseText(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	mock.ctxt.ResolveVariableFunc = func(name string, isSystem, isGlobal bool) (interface{}, error) {
		if name == "collation_server" && isSystem && !isGlobal {
			return "utf8mb4_general_ci", nil
		}
		return nil, nil
	}
	tableDef, err := buildTestCreateTableStmt(mock,
		"create table legacy_show(legacy_text varchar(10))")
	require.NoError(t, err)
	tableDef.DefaultCharset = uint32(types.CharsetLegacy)
	FindColumn(tableDef.Cols, "legacy_text").Typ.Charset = uint32(types.CharsetLegacy)
	require.Equal(t, "B", textMinForShowCreateTest(t,
		FindColumn(tableDef.Cols, "legacy_text").Typ))

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, showSQL, ") COLLATE=utf8mb4_bin")

	roundTripped, err := buildTestCreateTableStmt(mock, showSQL)
	require.NoError(t, err)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), roundTripped.DefaultCharset)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin),
		FindColumn(roundTripped.Cols, "legacy_text").Typ.Charset)
	require.Equal(t, "B", textMinForShowCreateTest(t,
		FindColumn(roundTripped.Cols, "legacy_text").Typ))
}

func TestShowCreateRoundTripsLegacyColumnWithGeneralDefault(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef, err := buildTestCreateTableStmt(mock,
		"create table migrated_default(legacy_text varchar(10)) collate utf8mb4_general_ci")
	require.NoError(t, err)
	FindColumn(tableDef.Cols, "legacy_text").Typ.Charset = uint32(types.CharsetLegacy)

	showSQL, _, err := ConstructCreateTableSQL(&mock.ctxt, tableDef, nil, false, nil)
	require.NoError(t, err)
	require.Contains(t, showSQL, "`legacy_text` varchar(10) COLLATE utf8mb4_bin")

	roundTripped, err := buildTestCreateTableStmt(mock, showSQL)
	require.NoError(t, err)
	require.Equal(t, uint32(types.CharsetUTF8), roundTripped.DefaultCharset)
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin),
		FindColumn(roundTripped.Cols, "legacy_text").Typ.Charset)
	require.Equal(t, "B", textMinForShowCreateTest(t,
		FindColumn(roundTripped.Cols, "legacy_text").Typ))
}

func textMinForShowCreateTest(t *testing.T, typ plan.Type) string {
	t.Helper()
	mp := mpool.MustNewZero()
	runtimeType := types.NewWithCharset(
		types.T(typ.Id), typ.Width, typ.Scale, uint8(typ.Charset))
	input := vector.NewVec(runtimeType, mp)
	defer input.Free(mp)
	for _, value := range []string{"a", "B"} {
		require.NoError(t, vector.AppendBytes(input, []byte(value), false, mp))
	}

	exec, err := aggexec.MakeAgg(mp, aggexec.AggIdOfMin, false, runtimeType)
	require.NoError(t, err)
	defer exec.Free()
	require.NoError(t, exec.GroupGrow(1))
	require.NoError(t, exec.BulkFill(0, []*vector.Vector{input}))

	results, err := exec.Flush()
	require.NoError(t, err)
	require.Len(t, results, 1)
	defer results[0].Free(mp)
	return string(results[0].GetBytesAt(0))
}

func TestFormatColTypeBoolean(t *testing.T) {
	require.Equal(t, "BOOL", types.T_bool.String())
	for _, width := range []int32{0, 1, 64, -1} {
		require.Equal(t, "BOOLEAN", FormatColType(plan.Type{Id: int32(types.T_bool), Width: width, Scale: 3}))
	}
}

func TestConstructCreateTableSQLScalarRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name, mode, members string
	}{
		{"default", "", `'UP','Down','O''Brien','Back\\slash','Back\\''quote'`},
		{"no_backslash_escapes", "NO_BACKSLASH_ESCAPES", `'UP','Down','O''Brien','Back\slash','Back\''quote'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false, newPlanTestProcess(t))
			ctx.SetSqlModeOverride(tc.mode)
			stmt, err := mysql.ParseOneWithSQLMode(t.Context(), fmt.Sprintf(`create table scalar_roundtrip (
				id int primary key, flag bool default null,
				enabled boolean not null default true, disabled bool default false,
				n int unsigned, amount decimal(10,2), integer_flag tinyint(1),
				empty_enum enum(''), enum_flag enum(%s), set_flag set(%s))`, tc.members, tc.members), 1, tc.mode)
			require.NoError(t, err)
			t.Cleanup(stmt.Free)
			p, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			original := p.GetDdl().GetCreateTable().GetTableDef()
			enumType := FindColumn(original.Cols, "enum_flag").Typ
			members, err := types.DecodeEnumMembers(enumType.Enumvalues, enumType.GetEnumEncoding())
			require.NoError(t, err)
			require.Equal(t, []string{"UP", "Down", "O'Brien", `Back\slash`, `Back\'quote`}, []string(members))
			require.Equal(t, `UP,Down,O'Brien,Back\slash,Back\'quote`, FindColumn(original.Cols, "set_flag").Typ.Enumvalues)
			for _, compilerCtx := range []CompilerContext{ctx, nil} {
				replayMode := tc.mode
				if compilerCtx == nil {
					// Background consumers deliberately emit default-mode SQL.
					replayMode = ""
				}
				sql, rewritten, err := ConstructCreateTableSQL(compilerCtx, original, nil, false, nil)
				require.NoError(t, err)
				if rewritten != nil {
					t.Cleanup(rewritten.Free)
				}
				require.Contains(t, sql, "`flag` boolean DEFAULT NULL")
				require.Contains(t, sql, "`empty_enum` enum('')")
				parsed, err := mysql.ParseOneWithSQLMode(t.Context(), sql, 1, replayMode)
				require.NoError(t, err)
				func() {
					defer parsed.Free()
					replayed, err := BuildPlan(ctx, parsed, false, nil)
					require.NoError(t, err)
					cols := replayed.GetDdl().GetCreateTable().GetTableDef().Cols
					for _, name := range []string{"flag", "enabled", "disabled", "n", "amount", "integer_flag", "empty_enum", "enum_flag", "set_flag"} {
						before, after := FindColumn(original.Cols, name), FindColumn(cols, name)
						require.NotNil(t, after, name)
						require.Equal(t, before.Typ, after.Typ, name)
						require.Equal(t, before.Default.NullAbility, after.Default.NullAbility, name)
						if types.T(before.Typ.Id) == types.T_bool {
							require.Equal(t, before.Default.Expr, after.Default.Expr, name)
						}
					}
					for _, name := range []string{"flag", "enabled", "disabled"} {
						require.Equal(t, int32(types.T_bool), FindColumn(cols, name).Typ.Id)
					}
				}()
			}
		})
	}
}

func TestShowCreateHiveCatalogAlias(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	td := &plan.TableDef{Name: "events", DbName: "db", TableType: catalog.SystemExternalRel, FeatureFlag: features.HiveExternal,
		Createsql: `{"HiveTable":{"Catalog":"lake","Database":"sales","Table":"orders","CatalogID":3},"Format":"parquet","HivePartitioning":true,"ScanType":1,"Option":["hive_catalog_version","1"]}`}
	stmtSQL, stmt, err := ConstructCreateTableSQL(&mock.ctxt, td, nil, true, nil)
	require.NoError(t, err)
	require.NotNil(t, stmt)
	require.Equal(t, "CREATE EXTERNAL TABLE `db`.`events` FROM HIVE CATALOG `lake` DATABASE `sales` TABLE `orders`", stmtSQL)
	require.False(t, IsWritableFileExternalTableDef(td))
	require.Error(t, RejectFileExternalTruncate(t.Context(), td, td.Name))
}
