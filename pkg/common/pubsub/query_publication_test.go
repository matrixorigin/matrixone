// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pubsub

import (
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/require"
)

func TestQueryPublicationDefinitionAdmission(t *testing.T) {
	d := QueryPublicationDefinition{
		Version: QueryPublicationVersion,
		ID:      "f6fc634f-d5c5-4d6c-808f-e99117f04fb3",
		SQL:     "select t.id from t",
		Sources: []QueryPublicationSource{{Name: "t", LogicalID: 1}},
		Columns: []QueryPublicationColumn{{Name: "id"}},
	}
	b, err := json.Marshal(d)
	require.NoError(t, err)
	actual, err := DecodeQueryPublication(string(b))
	require.NoError(t, err)
	require.Equal(t, d, *actual)

	for _, raw := range []string{"", "{", strings.Repeat(" ", MaxQueryPublicationDefinitionBytes+1)} {
		_, err = DecodeQueryPublication(raw)
		require.Error(t, err)
	}
	for _, mutate := range []func(*QueryPublicationDefinition){
		func(a *QueryPublicationDefinition) { a.Version++ },
		func(a *QueryPublicationDefinition) { a.ID = "" },
		func(a *QueryPublicationDefinition) { a.Sources = nil },
		func(a *QueryPublicationDefinition) {
			a.Sources = []QueryPublicationSource{{
				Name: "t", LogicalID: 1,
				RestoreOrigin: &QueryPublicationRestoreOrigin{LogicalID: 5, PhysicalID: 5, ColumnSequences: []uint32{1}},
			}}
		},
		func(a *QueryPublicationDefinition) {
			a.Columns = []QueryPublicationColumn{{Name: "id", Type: plan.Type{Id: 256}}}
		},
		func(a *QueryPublicationDefinition) { a.Columns = append(a.Columns, QueryPublicationColumn{Name: "ID"}) },
	} {
		candidate := d
		mutate(&candidate)
		raw, marshalErr := json.Marshal(candidate)
		require.NoError(t, marshalErr)
		_, err = DecodeQueryPublication(string(raw))
		require.Error(t, err)
	}

	publication := &PubInfo{
		PubName: "a-b", DbName: "sale-db", SubAccountsStr: "one,two",
		ScopeKind: PublicationScopeQuery, QueryDefinition: string(b),
	}
	require.Equal(t, "a-b", publication.DisplayTables())
	require.Contains(t, publication.GetCreateSql(), "QUERY (select t.id from t)")
	require.False(t, InSubMetaTables(&plan.SubscriptionMeta{QueryDefinition: string(b), Tables: TableAll}, "a-b"))
	publication.InvalidScope = true
	require.Empty(t, publication.DisplayTables())
}

func TestQueryPublicationUnavailableAtCatalogLimit(t *testing.T) {
	typ := plan.Type{Id: int32(types.T_int32), NotNullable: true}
	original := QueryPublicationDefinition{
		Version:               QueryPublicationVersion,
		ID:                    "f6fc634f-d5c5-4d6c-808f-e99117f04fb3",
		SQL:                   "select t.id from t",
		SQLMode:               "MATRIXONE_NATIVE",
		DivPrecisionIncrement: 7,
		LowerCaseTableNames:   1,
		Sources: []QueryPublicationSource{{
			Name: "t", LogicalID: 5, PhysicalID: 12,
			Columns: []QueryPublicationColumn{{Name: "id", Sequence: 2, Type: typ}},
			RestoreOrigin: &QueryPublicationRestoreOrigin{
				LogicalID: 5, PhysicalID: 8, ColumnSequences: []uint32{1},
				ColumnOrigins: []api.CopyColumnIdentity{{PhysicalID: 6, Sequence: 1}},
			},
		}},
		Columns: []QueryPublicationColumn{{Name: "id", Type: typ}},
	}
	healthy, err := json.Marshal(original)
	require.NoError(t, err)
	for _, size := range []int{65516, 65517, 65518, 65535, 65536} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			prior := original
			prior.SQL += strings.Repeat(" ", size-len(healthy))
			raw, err := json.Marshal(prior)
			require.NoError(t, err)
			require.Len(t, raw, size)
			loaded, err := DecodeQueryPublication(string(raw))
			require.NoError(t, err)
			require.Equal(t, prior, *loaded)

			writtenHealthy, err := MarshalQueryPublication(loaded)
			require.NoError(t, err)
			require.LessOrEqual(t, len(writtenHealthy), MaxStoredQueryPublicationDefinitionBytes)
			if size == MaxQueryPublicationDefinitionBytes {
				var legacy QueryPublicationDefinition
				require.NoError(t, json.Unmarshal(writtenHealthy, &legacy))
				require.Equal(t, prior, legacy)
			} else {
				require.Equal(t, raw, writtenHealthy)
			}
			loaded.Unavailable = true

			written, err := MarshalQueryPublication(loaded)
			require.NoError(t, err)
			require.LessOrEqual(t, len(written), MaxStoredQueryPublicationDefinitionBytes)
			require.Contains(t, string(written), `"Unavailable":true`)
			if size == 65516 {
				require.Contains(t, string(written), `"DivPrecisionIncrement":7`)
			} else {
				require.Contains(t, string(written), `"d":7`)
			}

			stale, err := DecodeQueryPublication(string(written))
			require.NoError(t, err)
			require.Equal(t, loaded, stale)
			again, err := MarshalQueryPublication(stale)
			require.NoError(t, err)
			require.Equal(t, written, again)
		})
	}
}

func TestQueryPublicationCompactPrecisionAdmission(t *testing.T) {
	definition := QueryPublicationDefinition{
		Version:     QueryPublicationVersion,
		ID:          "f6fc634f-d5c5-4d6c-808f-e99117f04fb3",
		SQL:         "select t.id from t",
		Sources:     []QueryPublicationSource{{Name: "t", LogicalID: 1}},
		Columns:     []QueryPublicationColumn{{Name: "id"}},
		Unavailable: true,
	}
	legacy, err := json.Marshal(definition)
	require.NoError(t, err)
	loaded, err := DecodeQueryPublication(string(legacy))
	require.NoError(t, err)
	require.Equal(t, definition, *loaded)
	compact := strings.Replace(string(legacy), `"DivPrecisionIncrement":0`, `"d":0`, 1)
	loaded, err = DecodeQueryPublication(compact)
	require.NoError(t, err)
	require.Equal(t, definition, *loaded)

	for _, invalid := range []string{
		strings.Replace(compact, `"d":0`, `"d":31`, 1),
		strings.Replace(compact, `"d":0`, `"d":-1`, 1),
		strings.Replace(compact, `"d":0`, `"d":"0"`, 1),
		strings.Replace(compact, `"d":0`, `"d":0,"DivPrecisionIncrement":1`, 1),
		strings.Replace(compact, `"Unavailable":true`, `"Unavailable":false`, 1),
	} {
		_, err := DecodeQueryPublication(invalid)
		require.Error(t, err)
	}
}

func TestQueryPublicationDeclaredLabelTypes(t *testing.T) {
	execution := plan.Type{Id: int32(types.T_varchar), Width: 65535, NotNullable: true}
	col := QueryPublicationColumn{Name: "label", Type: execution}
	require.Equal(t, execution, col.MetadataType())
	for _, declared := range []plan.Type{
		{Id: int32(types.T_enum), Enumvalues: "x,wide", NotNullable: true},
		{Id: int32(types.T_enum), NotNullable: true},
		{Id: int32(types.T_uint64), Enumvalues: "x,wide", NotNullable: true},
	} {
		col.DeclaredType = &declared
		definition := QueryPublicationDefinition{
			Version: QueryPublicationVersion,
			ID:      "f6fc634f-d5c5-4d6c-808f-e99117f04fb3",
			SQL:     "select t.label from t",
			Sources: []QueryPublicationSource{{Name: "t", LogicalID: 1}},
			Columns: []QueryPublicationColumn{col},
		}
		raw, err := json.Marshal(definition)
		require.NoError(t, err)
		loaded, err := DecodeQueryPublication(string(raw))
		require.NoError(t, err)
		require.Equal(t, execution, loaded.Columns[0].Type)
		require.Equal(t, declared, loaded.Columns[0].MetadataType())
	}
	for _, invalid := range []plan.Type{
		{Id: int32(types.T_int32), NotNullable: true},
		{Id: int32(types.T_uint64), NotNullable: true},
		{Id: int32(types.T_enum), Enumvalues: "nullable"},
		{Id: int32(types.T_enum), NotNullable: true, Table: "private"},
		{Id: int32(types.T_enum), NotNullable: true, AutoIncr: true},
	} {
		col.DeclaredType = &invalid
		require.False(t, col.validOutputType())
	}
}

func TestSameQueryPublicationAuthorizationSeparatesLogicalAndPhysicalChanges(t *testing.T) {
	makeDefinition := func() *QueryPublicationDefinition {
		typ := plan.Type{Id: int32(types.T_varchar), Width: 12}
		return &QueryPublicationDefinition{
			Version: QueryPublicationVersion, ID: "f6fc634f-d5c5-4d6c-808f-e99117f04fb3",
			SQL: "select source.label from source", DivPrecisionIncrement: 4,
			Sources: []QueryPublicationSource{
				{Name: "source", LogicalID: 41, PhysicalID: 41,
					Columns: []QueryPublicationColumn{{Name: "label", Sequence: 1, Type: typ}}},
			},
			Columns: []QueryPublicationColumn{{Name: "label", Type: typ}},
		}
	}
	original, copied := makeDefinition(), makeDefinition()
	copied.Sources[0].PhysicalID = 57
	copied.Sources[0].Columns[0].Sequence = 2
	require.True(t, SameQueryPublicationAuthorization(original, copied))
	require.True(t, SameQueryPublicationAuthorization(copied, original))
	for name, change := range map[string]func(*QueryPublicationDefinition){
		"definition identity": func(d *QueryPublicationDefinition) { d.ID = "99e64a90-2a7b-47fd-99ca-27a93dca1a3d" },
		"source identity":     func(d *QueryPublicationDefinition) { d.Sources[0].LogicalID++ },
		"source name":         func(d *QueryPublicationDefinition) { d.Sources[0].Name = "other" },
		"source type":         func(d *QueryPublicationDefinition) { d.Sources[0].Columns[0].Type.Width++ },
		"output name":         func(d *QueryPublicationDefinition) { d.Columns[0].Name = "other" },
		"SQL definition":      func(d *QueryPublicationDefinition) { d.SQL += " where 0=1" },
		"SQL mode":            func(d *QueryPublicationDefinition) { d.SQLMode = "MATRIXONE_NATIVE" },
		"version":             func(d *QueryPublicationDefinition) { d.Version++ },
		"unavailable":         func(d *QueryPublicationDefinition) { d.Unavailable = true },
	} {
		t.Run(name, func(t *testing.T) {
			changed := makeDefinition()
			change(changed)
			require.False(t, SameQueryPublicationAuthorization(original, changed))
			require.False(t, SameQueryPublicationAuthorization(changed, original))
		})
	}
}
