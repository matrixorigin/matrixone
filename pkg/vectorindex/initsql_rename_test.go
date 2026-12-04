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

package vectorindex

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func renameColumns(m map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		for from, to := range m {
			if strings.EqualFold(from, name) {
				return to, true
			}
		}
		return "", false
	}
}

func TestRenameBuildConfig(t *testing.T) {
	cfg := IndexTableConfig{
		DbName: "db", SrcTable: "t", MetadataTable: "__meta", IndexTable: "__idx",
		PKey: "src.id", KeyPart: "v", IncludeColumns: []string{"a", "b"}, ThreadsBuild: 4,
	}
	raw, err := json.Marshal(cfg)
	require.NoError(t, err)
	column := renameColumns(map[string]string{"id": "pk", "v": "vec", "b": "b2"})

	got, err := RenameBuildConfig(string(raw), "t", "t2", column)
	require.NoError(t, err)
	var renamed IndexTableConfig
	require.NoError(t, json.Unmarshal([]byte(got), &renamed))
	want := cfg
	want.SrcTable, want.PKey, want.KeyPart, want.IncludeColumns = "t2", "src.pk", "vec", []string{"a", "b2"}
	require.Equal(t, want, renamed)

	same, err := RenameBuildConfig(string(raw), "t", "t", renameColumns(nil))
	require.NoError(t, err)
	require.Equal(t, string(raw), same)

	unqualified, err := RenameBuildConfig(`{"pkey":"id","src":"other"}`, "t", "t2", column)
	require.NoError(t, err)
	require.Equal(t, `{"pkey":"pk","src":"other"}`, unqualified)

	notJSON, err := RenameBuildConfig("x", "t", "t2", column)
	require.NoError(t, err)
	require.Equal(t, "x", notJSON)
	_, err = RenameBuildConfig(`{"src":1}`, "t", "t2", column)
	require.Error(t, err)
	_, err = RenameBuildConfig(`{"include_columns":"a"}`, "t", "t2", column)
	require.Error(t, err)
	_, err = RenameBuildConfig(`{bad`, "t", "t2", column)
	require.Error(t, err)
}

func TestRenameIncludedColumnsParam(t *testing.T) {
	column := renameColumns(map[string]string{"b": "b2"})
	got, err := RenameIncludedColumnsParam(`{"lists":"2","included_columns":"a,b"}`, column)
	require.NoError(t, err)
	require.Equal(t, `{"included_columns":"a,b2","lists":"2"}`, got)

	for _, params := range []string{`{"lists":"2"}`, `{"included_columns":"a"}`, ``} {
		same, err := RenameIncludedColumnsParam(params, column)
		require.NoError(t, err)
		require.Equal(t, params, same)
	}
	_, err = RenameIncludedColumnsParam(`{"included_columns":1}`, column)
	require.Error(t, err)
}

func TestBuildLiteralRenamer(t *testing.T) {
	rename := BuildLiteralRenamer("ivf_create", "t", "t2", renameColumns(map[string]string{"b": "b2"}))
	got, err := rename("ivf_create", 0, `{"included_columns":"b"}`)
	require.NoError(t, err)
	require.Equal(t, `{"included_columns":"b2"}`, got)
	got, err = rename("ivf_create", 1, `{"src":"t"}`)
	require.NoError(t, err)
	require.Equal(t, `{"src":"t2"}`, got)
	for _, tc := range []struct {
		fn  string
		arg int
	}{{"ivf_create", 2}, {"cagra_create", 1}} {
		got, err = rename(tc.fn, tc.arg, `{"src":"t"}`)
		require.NoError(t, err)
		require.Equal(t, `{"src":"t"}`, got)
	}
}
