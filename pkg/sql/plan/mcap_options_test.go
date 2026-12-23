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

package plan

import (
	"context"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/stage"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestMCAPSourceOptions(t *testing.T) {
	stageDef := stage.StageDef{
		Url: &url.URL{Scheme: "s3", Host: "bucket", Path: "/prefix/*.mcap"},
		Credentials: map[string]string{
			stage.PARAMKEY_AWS_KEY_ID: "key", stage.PARAMKEY_AWS_SECRET_KEY: "secret",
			stage.PARAMKEY_AWS_REGION: "region", stage.PARAMKEY_ENDPOINT: "https://example.com",
		},
	}
	for _, source := range []struct {
		name     string
		init     func(*tree.ExternParam) error
		scanType int
	}{
		{"infile", InitInfileParam, tree.INFILE},
		{"s3", InitS3Param, tree.S3},
		{"stage", func(p *tree.ExternParam) error { return InitStageS3Param(p, stageDef) }, tree.INFILE},
	} {
		t.Run(source.name, func(t *testing.T) {
			base := []string{"FILEPATH", "recordings/*.mcap", "FORMAT", "MCAP", "TOPIC", " /a'B "}
			for _, tc := range []struct {
				name    string
				options []string
				ok      bool
			}{
				{"valid", base, true},
				{"duplicate_format", append(slices.Clone(base), "format", "csv"), false},
				{"mcap_after_csv", append([]string{"format", "csv"}, base...), false},
				{"duplicate_path", append(slices.Clone(base), "FILEPATH", "other.mcap"), false},
				{"duplicate_topic", append(slices.Clone(base), "topic", "/b"), false},
				{"jsondata_before", append([]string{"jsondata", "object"}, base...), false},
				{"jsondata_after", append(slices.Clone(base), "jsondata", "object"), false},
				{"compression", append(slices.Clone(base), "compression", "gzip"), false},
				{"missing_topic", base[:4], false},
				{"empty_topic", append(slices.Clone(base[:4]), "topic", ""), false},
				{"long_topic", append(slices.Clone(base[:4]), "topic", strings.Repeat("x", MCAPMaxTopicBytes+1)), false},
				{"invalid_utf8", append(slices.Clone(base[:4]), "topic", string([]byte{255})), false},
				{"allow_missing", append(slices.Clone(base), "allow_missing", "true"), false},
				{"wrong_format", []string{"filepath", "x", "format", "csv", "topic", "/a"}, false},
				{"missing_path", base[2:], false},
				{"odd_options", append(slices.Clone(base), "format"), false},
				{"hive", append(slices.Clone(base), "hive_partitioning", "true"), false},
				{"arrow", append(slices.Clone(base), "arrow_container", "auto"), false},
				{"write_pattern", append(slices.Clone(base), "write_file_pattern", "stage://s/x"), false},
				{"comment", append(slices.Clone(base), "comment", "#"), false},
				{"old_jsonline", []string{"filepath", "x", "jsondata", "object"}, true},
				{"old_parquet", []string{"filepath", "x", "format", "parquet"}, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					p := &tree.ExternParam{ExParamConst: tree.ExParamConst{Option: slices.Clone(tc.options), ScanType: source.scanType}}
					err := source.init(p)
					if !tc.ok {
						require.Error(t, err)
						return
					}
					require.NoError(t, err)
					if tc.name == "valid" {
						require.Equal(t, tree.MCAP, p.Format)
						require.Equal(t, " /a'B ", GetMCAPTopic(p))
						require.Equal(t, tree.NOCOMPRESS, p.CompressType)
						if source.name == "stage" {
							require.Equal(t, "prefix/*.mcap", strings.TrimPrefix(p.Filepath, "/"))
						}
					}
				})
			}
		})
	}
}

func TestMCAPLoadOptions(t *testing.T) {
	const prefix = "load data infile {'filepath'='r.mcap','format'='mcap'}"
	for _, tc := range []struct {
		name, sql   string
		wantMissing bool
		ok          bool
	}{
		{"valid", prefix + " into table t from '/a', into table t2 from '/A' (c)", false, true},
		{"allow_missing", "load data infile {'filepath'='r.mcap','format'='mcap','allow_missing'='TRUE'} into table t from '/a'", true, true},
		{"topic_option", "load data infile {'filepath'='r.mcap','format'='mcap','topic'='/a'} into table t from '/a'", false, false},
		{"bad_allow", "load data infile {'filepath'='r.mcap','format'='mcap','allow_missing'='1'} into table t from '/a'", false, false},
		{"ordinary_grammar", prefix + " into table t", false, false},
		{"ordinary_format", "load data infile 'r.csv' into table t from '/a'", false, false},
		{"local", strings.Replace(prefix, "data infile", "data local infile", 1) + " into table t from '/a'", false, false},
		{"inline", "load data inline format='mcap', data='x' into table t from '/a'", false, false},
		{"ignore", prefix + " ignore into table t from '/a'", false, false},
		{"replace", prefix + " replace into table t from '/a'", false, false},
		{"parallel", prefix + " into table t from '/a' parallel 'true'", false, false},
		{"lenient", prefix + " into table t from '/a' strict 'false'", false, false},
		{"duplicate_topics", prefix + " into table t from '/a', into table t2 from '/a'", false, false},
		{"duplicate_columns", prefix + " into table t from '/a' (c,C)", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := mysql.ParseOne(context.Background(), tc.sql, 1)
			require.NoError(t, err)
			load := stmt.(*tree.Load)
			p, err := prepareMCAPLoadOptions(context.Background(), load)
			if !tc.ok {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, p)
			require.Nil(t, load.Param.MCAPLoad)
			require.Equal(t, tc.wantMissing, p.MCAPLoad.AllowMissing)
			require.NoError(t, InitInfileParam(p))
			raw, err := marshalLoadSourceParam(p)
			require.NoError(t, err)
			var decoded tree.ExternParam
			require.NoError(t, json.Unmarshal([]byte(raw), &decoded))
			require.Equal(t, p.MCAPLoad, decoded.MCAPLoad)
			require.Error(t, ValidateExternalMCAPOptions(context.Background(), &decoded))
		})
	}
}

func TestMCAPExternalPersistenceAndShow(t *testing.T) {
	for _, tc := range []struct {
		name, source, filepath string
		mcap                   bool
	}{
		{"infile", `infile {'filepath'='/dir/*.mcap','format'='mcap','topic'='/a''b\\c'}`, "/dir/*.mcap", true},
		{"stage", `infile {'filepath'='stage://s/*.mcap','format'='mcap','topic'='/a''b\\c'}`, "stage://s/*.mcap", true},
		{"s3", `url s3option {'filepath'='dir/*.mcap','format'='mcap','topic'='/a''b\\c','bucket'='b','access_key_id'='fake-key','secret_access_key'='fake-secret'}`, "dir/*.mcap", true},
		{"old_json", `infile {'filepath'='dir/*.jsonl','jsondata'='object'}`, "dir/*.jsonl", false},
		{"old_parquet", `infile {'filepath'='dir/*.parquet','format'='parquet'}`, "dir/*.parquet", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			ctx := mock.CurrentContext()
			build := func(sql string) *TableDef {
				stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
				require.NoError(t, err, sql)
				t.Cleanup(stmt.Free)
				p, err := BuildPlan(ctx, stmt, false, nil)
				require.NoError(t, err, sql)
				def := p.GetDdl().GetCreateTable().GetTableDef()
				for _, d := range def.Defs {
					for _, prop := range d.GetProperties().GetProperties() {
						if prop.Key == catalog.SystemRelAttr_CreateSQL {
							def.Createsql = prop.Value
						}
					}
				}
				require.NotEmpty(t, def.Createsql)
				return def
			}
			def := build("create external table e (a int) " + tc.source)
			show, _, err := ConstructCreateTableSQL(&mock.ctxt, def, nil, false, nil)
			require.NoError(t, err)
			require.NotContains(t, show, "fake-key")
			require.NotContains(t, show, "fake-secret")
			replayed := build(show)
			for _, saved := range []*TableDef{def, replayed} {
				var p tree.ExternParam
				require.NoError(t, json.Unmarshal([]byte(saved.Createsql), &p))
				require.Nil(t, p.MCAPLoad)
				require.Nil(t, p.S3Param)
				require.Equal(t, tc.filepath, GetFilePathFromParam(&p))
				if tc.mcap {
					require.NoError(t, ValidateExternalMCAPOptions(ctx.GetContext(), &p))
					require.Equal(t, tree.MCAP, p.Format)
					require.Equal(t, `/a'b\c`, GetMCAPTopic(&p))
				}
			}
		})
	}
}

func TestMCAPSnapshotTarget(t *testing.T) {
	stmt, err := mysql.ParseOne(context.Background(), "load data infile {'filepath'='r.mcap','format'='mcap'} into table t from '/a', into table t2{snapshot='s'} from '/b'", 1)
	require.NoError(t, err)
	require.ErrorContains(t, rejectSnapshotQualifiedWriteTarget(NewMockCompilerContext(false, nil), stmt), "snapshot-qualified")
}

func TestMCAPExternalSyntheticColumns(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	const table = "mcap_external"
	ctx.objects[table] = &ObjectRef{DbName: "tpch", ObjName: table, Obj: 4344}
	ctx.tables[table] = externalTableDef(table, durableExternalCreateSQL(t,
		"create external table mcap_external (id bigint) infile {'filepath'='/not-present/*.mcap','format'='mcap','topic'='/a'}"))
	build := func(sql string) (*Plan, error) {
		stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildPlan(ctx, stmt, false, nil)
	}
	p, err := build("select id, __mo_filepath from mcap_external")
	require.NoError(t, err)
	var scan *Node
	for _, node := range p.GetQuery().Nodes {
		if node.NodeType == plan.Node_EXTERNAL_SCAN {
			scan = node
		}
	}
	require.NotNil(t, scan)
	require.Len(t, scan.TableDef.Cols, 2)
	require.Equal(t, catalog.ExternalFilePathColId, scan.TableDef.Cols[1].ColId)
	for _, name := range []string{catalog.ExternalFileLine, catalog.ExternalErrorMessage, catalog.ExternalErrorText} {
		_, err = build("select " + name + " from mcap_external")
		require.Error(t, err)
	}
}

func TestMCAPExternalRowCountProjection(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
	for _, tc := range []struct {
		name, options string
	}{
		{"mcap_external", "'format'='mcap','topic'='/a'"},
		{"csv_external", "'format'='csv'"},
	} {
		mock.ctxt.objects[tc.name] = &ObjectRef{DbName: "tpch", ObjName: tc.name, Obj: 4344}
		ddl := "create external table " + tc.name + " (id bigint) infile {'filepath'='/not-present/source'," + tc.options + "}"
		mock.ctxt.tables[tc.name] = externalTableDef(tc.name, durableExternalCreateSQL(t, ddl))
	}
	for _, tc := range []struct {
		query string
		col   string
	}{
		{"select count(*) from mcap_external", catalog.ExternalFilePath},
		{"select 7 from mcap_external", catalog.ExternalFilePath},
		{"select count(*) from mcap_external where rand() < 2", catalog.ExternalFilePath},
		{"select count(*) from mcap_external where id > 0", "id"},
		{"select count(id) from mcap_external", "id"},
		{"select id from mcap_external", "id"},
		{"select count(*) from csv_external", "id"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			p, err := runOneStmt(mock, t, tc.query)
			require.NoError(t, err)
			var scan *Node
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType == plan.Node_EXTERNAL_SCAN {
					scan = node
				}
			}
			require.NotNil(t, scan)
			require.Len(t, scan.TableDef.Cols, 1)
			require.Equal(t, tc.col, scan.TableDef.Cols[0].Name)
			if tc.col == catalog.ExternalFilePath {
				require.Equal(t, catalog.ExternalFilePathColId, scan.TableDef.Cols[0].ColId)
			}
		})
	}
}

func TestMCAPStageMetadataDoesNotPersistResolvedSource(t *testing.T) {
	p := &tree.ExternParam{ExParamConst: tree.ExParamConst{
		ScanType: tree.S3, Filepath: "resolved/*.mcap", StageFilepath: "stage://s/*.mcap",
		Format: tree.MCAP, Option: []string{"filepath", "stage://s/*.mcap", "format", "mcap", "topic", "/a"},
		FileSize: 123,
	}, ExParam: tree.ExParam{S3Param: &tree.S3Parameter{APIKey: "runtime-key", APISecret: "runtime-secret"}}}
	encoded, err := marshalExternalTableParam(p)
	require.NoError(t, err)
	require.NotContains(t, encoded, "runtime-key")
	require.NotContains(t, encoded, "runtime-secret")
	var decoded tree.ExternParam
	require.NoError(t, json.Unmarshal([]byte(encoded), &decoded))
	require.Equal(t, tree.INFILE, decoded.ScanType)
	require.Equal(t, "stage://s/*.mcap", decoded.Filepath)
	require.Zero(t, decoded.FileSize)
	require.Empty(t, decoded.StageFilepath)
	require.Equal(t, "runtime-secret", p.S3Param.APISecret)
}
