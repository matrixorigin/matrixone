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
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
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

	_, err = DecodeQueryPublication("")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
	_, err = DecodeQueryPublication("{")
	var syntaxErr *json.SyntaxError
	require.ErrorAs(t, err, &syntaxErr)

	for _, mutate := range []func(*QueryPublicationDefinition){
		func(a *QueryPublicationDefinition) { a.Version++ },
		func(a *QueryPublicationDefinition) { a.ID = "" },
		func(a *QueryPublicationDefinition) { a.Sources = nil },
		func(a *QueryPublicationDefinition) {
			a.Columns = []QueryPublicationColumn{{Name: "id", Type: plan.Type{Id: 256}}}
		},
		func(a *QueryPublicationDefinition) {
			a.Columns = []QueryPublicationColumn{{Name: "id", Type: plan.Type{Id: 254}}}
		},

		func(a *QueryPublicationDefinition) {
			columns := append([]QueryPublicationColumn(nil), a.Columns...)
			a.Columns = append(columns, QueryPublicationColumn{Name: "ID"})
		},
		func(a *QueryPublicationDefinition) { a.Sources = []QueryPublicationSource{{Name: "t"}} },
		func(a *QueryPublicationDefinition) {
			a.Sources = []QueryPublicationSource{
				{Name: "t", LogicalID: 1, Columns: []QueryPublicationColumn{{Name: "id"}, {Name: "id"}}},
			}
		},
	} {
		candidate := d
		mutate(&candidate)
		raw, marshalErr := json.Marshal(candidate)
		require.NoError(t, marshalErr)
		_, err = DecodeQueryPublication(string(raw))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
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

func TestQueryPublicationDefinitionSizeLimits(t *testing.T) {
	require.Equal(t, 64<<10, MaxNewQueryPublicationDefinitionBytes)
	require.Equal(t, 128<<10, MaxQueryPublicationDefinitionBytes)
	for _, test := range []struct {
		size            int
		admitted        bool
		catalogReadable bool
	}{
		{size: 64 << 10, admitted: true, catalogReadable: true},
		{size: (64 << 10) + 1, catalogReadable: true},
		{size: 128 << 10, catalogReadable: true},
		{size: (128 << 10) + 1},
	} {
		definition := &QueryPublicationDefinition{
			Version: QueryPublicationVersion,
			ID:      "f6fc634f-d5c5-4d6c-808f-e99117f04fb3",
			SQL:     "select '名字 <&>' from t where '' is not null",
			Sources: []QueryPublicationSource{{Name: "t", LogicalID: 1}},
			Columns: []QueryPublicationColumn{{Name: "s"}},
		}
		raw, err := json.Marshal(definition)
		require.NoError(t, err)
		definition.SQL = strings.Replace(definition.SQL, "''", "'"+strings.Repeat("x", test.size-len(raw))+"'", 1)
		raw, err = json.Marshal(definition)
		require.NoError(t, err)
		require.Len(t, raw, test.size)

		newDefinition, err := EncodeNewQueryPublication(definition)
		if test.admitted {
			require.NoError(t, err)
			require.Equal(t, raw, newDefinition)
		} else {
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)
			require.Nil(t, newDefinition)
		}
		persisted, writeErr := EncodeQueryPublication(definition)
		reloaded, readErr := DecodeQueryPublication(string(raw))
		if test.catalogReadable {
			require.NoError(t, writeErr)
			require.NoError(t, readErr)
			require.Equal(t, raw, persisted)
			require.Equal(t, definition, reloaded)
		} else {
			require.True(t, moerr.IsMoErrCode(writeErr, moerr.ErrInvalidInput), "%v", writeErr)
			require.True(t, moerr.IsMoErrCode(readErr, moerr.ErrInvalidInput), "%v", readErr)
			require.Nil(t, persisted)
			require.Nil(t, reloaded)
		}
	}
}

func TestQueryPublicationDefinitionSizeAfterRepeatedRemap(t *testing.T) {
	definition := &QueryPublicationDefinition{
		Version: QueryPublicationVersion,
		ID:      "f6fc634f-d5c5-4d6c-808f-e99117f04fb3",
		SQL:     "select a from t join u where '' is not null",
		Sources: []QueryPublicationSource{
			{Name: "t", LogicalID: 1, PhysicalID: 2, Columns: []QueryPublicationColumn{{Name: "a"}}},
			{Name: "u", LogicalID: 3, PhysicalID: 4},
		},
		Columns: []QueryPublicationColumn{{Name: "a"}},
	}
	raw, err := json.Marshal(definition)
	require.NoError(t, err)
	definition.SQL = strings.Replace(definition.SQL, "''",
		"'"+strings.Repeat("x", MaxNewQueryPublicationDefinitionBytes-len(raw))+"'", 1)
	original, err := EncodeNewQueryPublication(definition)
	require.NoError(t, err)
	for _, test := range []struct {
		logicalID  uint64
		physicalID uint64
		sequence   uint32
		growth     int
	}{
		{logicalID: 10, physicalID: 20, sequence: 10, growth: 3},
		{logicalID: math.MaxUint64 - 1, physicalID: math.MaxUint64, sequence: InvalidQueryPublicationColumn, growth: 47},
		{logicalID: 1, physicalID: 2, sequence: 0},
		{logicalID: math.MaxUint64 - 1, physicalID: math.MaxUint64, sequence: InvalidQueryPublicationColumn, growth: 47},
	} {
		remapped, err := DecodeQueryPublication(string(original))
		require.NoError(t, err)
		remapped.Sources[0].LogicalID = test.logicalID
		remapped.Sources[0].PhysicalID = test.physicalID
		remapped.Sources[0].Columns[0].Sequence = test.sequence
		raw, err = EncodeQueryPublication(remapped)
		require.NoError(t, err)
		require.Len(t, raw, MaxNewQueryPublicationDefinitionBytes+test.growth)
		reloaded, err := DecodeQueryPublication(string(raw))
		require.NoError(t, err)
		require.Equal(t, definition.SQL, reloaded.SQL)
		require.Equal(t, definition.Columns, reloaded.Columns)
		require.Equal(t, definition.Sources[1], reloaded.Sources[1])
		require.Equal(t, remapped, reloaded)
		original = raw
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
		{Id: int32(types.T_uint64), EnumCollation: types.EnumCollationUTF8Bin, NotNullable: true},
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
		{Id: int32(types.T_uint64), EnumCollation: 255, NotNullable: true},
		{Id: int32(types.T_uint64), EnumCollation: types.EnumCollationUTF8Bin, EnumEncoding: 1, NotNullable: true},
		{Id: int32(types.T_enum), Enumvalues: "nullable"},
		{Id: int32(types.T_enum), NotNullable: true, Table: "private"},
		{Id: int32(types.T_enum), NotNullable: true, AutoIncr: true},
	} {
		col.DeclaredType = &invalid
		require.False(t, col.validOutputType())
	}
}

func TestQueryPublicationJSONUsesCatalogCharset(t *testing.T) {
	text := plan.Type{Id: int32(types.T_varchar), Width: 12, NotNullable: true}
	legacy := QueryPublicationColumn{Name: "legacy", Type: text, Charset: QueryPublicationCharset(text, false)}
	derived := QueryPublicationColumn{Name: "derived", Type: text, Charset: QueryPublicationCharset(text, true)}
	legacyJSON, err := json.Marshal(legacy)
	require.NoError(t, err)
	require.NotContains(t, string(legacyJSON), "charset")
	derivedJSON, err := json.Marshal(derived)
	require.NoError(t, err)
	require.Contains(t, string(derivedJSON), `"charset":3`)
	var decoded QueryPublicationColumn
	require.NoError(t, json.Unmarshal(derivedJSON, &decoded))
	require.Equal(t, derived, decoded)
}

func TestQueryPublicationLegacySetDisplayRank(t *testing.T) {
	const historical = `{
		"Version":1,"ID":"03637db8-b419-44a4-a750-63984a02a446",
		"SQL":"select flags from items where flags = 2",
		"Sources":[{"Name":"items","LogicalID":272647,"PhysicalID":272647,"Columns":[
			{"Name":"flags","Sequence":1,"Type":{"id":28,"enumvalues":"2,other"}}]}],
		"Columns":[{"Name":"flags","Type":{"id":61,"width":65535,"charset":3},
			"DeclaredType":{"id":28,"enumvalues":"2,other"}}]}`
	older, err := DecodeQueryPublication(historical)
	require.NoError(t, err)
	newerJSON := strings.Replace(historical, `"width":65535`,
		`"width":65535,"collation_coercibility":2,"collation_coercibility_set":true`, 1)
	newer, err := DecodeQueryPublication(newerJSON)
	require.NoError(t, err)
	old, ranked := older.Columns[0], newer.Columns[0]
	require.True(t, old.Matches(ranked))
	require.True(t, ranked.Matches(old))
	require.False(t, old.Type.CollationCoercibilitySet)

	changed := ranked
	changed.Type.CollationCoercibility = 4
	require.False(t, old.Matches(changed))
	changed = ranked
	changed.Charset = uint32(types.CharsetUTF8MB4Bin)
	require.False(t, old.Matches(changed))
	changed = ranked
	changed.Type.Width--
	require.False(t, old.Matches(changed))

	ordinary := old
	ordinary.DeclaredType = nil
	ranked.DeclaredType = nil
	require.False(t, ordinary.Matches(ranked))

	source := older.Sources[0].Columns[0]
	reboundSource := newer.Sources[0].Columns[0]
	require.True(t, source.Matches(reboundSource))
	reboundSource.Sequence++
	require.False(t, source.Matches(reboundSource))
	reboundSource = source
	reboundSource.Type.Enumvalues = "other,2"
	require.False(t, source.Matches(reboundSource))
}

func TestQueryPublicationJSONReadsMainAnd42EnumTypes(t *testing.T) {
	// main uses charset for field 8 on both string and ENUM types. Older
	// 4.2 definitions use enum_encoding for the latter.
	const mainDefinition = `{
		"Version":1,"ID":"f6fc634f-d5c5-4d6c-808f-e99117f04fb3","SQL":"select label from t",
		"Sources":[{"Name":"t","LogicalID":1,"Columns":[{"Name":"label",
			"Type":{"id":66,"enumvalues":"2#3:a,b0:","charset":1,"enum_collation":2}}]}],
		"Columns":[{"Name":"label","Type":{"id":61,"width":65535,"charset":2,
			"collation_coercibility":2,"collation_coercibility_set":true},
			"DeclaredType":{"id":66,"enumvalues":"2#3:a,b0:","charset":1,"enum_collation":2}}]}`
	old42Definition := strings.ReplaceAll(mainDefinition, `"charset":1`, `"enum_encoding":1`)
	fromMain, err := DecodeQueryPublication(mainDefinition)
	require.NoError(t, err)
	fromOld42, err := DecodeQueryPublication(old42Definition)
	require.NoError(t, err)
	require.Equal(t, fromMain, fromOld42)
	// Before the merge, 4.2 used the derived-string default on the
	// execution type while retaining the explicit binary declaration.
	historical42 := strings.Replace(old42Definition,
		`"charset":2,
			"collation_coercibility":2,"collation_coercibility_set":true`, `"charset":3`, 1)
	historical, err := DecodeQueryPublication(historical42)
	require.NoError(t, err)
	require.True(t, historical.Columns[0].Matches(fromMain.Columns[0]))
	require.Equal(t, uint32(types.CharsetUTF8), historical.Columns[0].Charset)
	require.False(t, historical.Columns[0].Type.CollationCoercibilitySet)

	column := fromMain.Columns[0]
	require.Equal(t, uint32(types.CharsetUTF8MB4Bin), column.Charset)
	require.Equal(t, types.EnumEncodingFramed, column.DeclaredType.EnumEncoding)
	members, err := types.DecodeEnumMembers(column.DeclaredType.Enumvalues, column.DeclaredType.EnumEncoding)
	require.NoError(t, err)
	require.Equal(t, types.EnumMembers{"a,b", ""}, members)

	bound := column
	bound.Type.EnumEncoding = uint32(types.CharsetUTF8MB4Bin)
	require.Equal(t, bound.Charset, QueryPublicationCharset(bound.Type, true))
	require.True(t, column.Matches(bound))
	bound.Type.CollationCoercibility = 4
	require.False(t, column.Matches(bound))
	bound.Type.CollationCoercibility = 2
	bound.Charset = uint32(types.CharsetUTF8)
	require.False(t, column.Matches(bound))

	raw, err := json.Marshal(fromMain)
	require.NoError(t, err)
	require.Contains(t, string(raw), `"charset":1`)
	require.NotContains(t, string(raw), `"enum_encoding"`)
	reloaded, err := DecodeQueryPublication(string(raw))
	require.NoError(t, err)
	require.Equal(t, fromMain, reloaded)

	_, err = DecodeQueryPublication(strings.Replace(mainDefinition, `"charset":2,`, `"charset":2,"enum_encoding":2,`, 1))
	require.NoError(t, err)
	_, err = DecodeQueryPublication(strings.Replace(mainDefinition, `"charset":2,`, `"charset":2,"enum_encoding":4,`, 1))
	require.Error(t, err)
}

func TestMatchQueryPublicationReadDefinitions(t *testing.T) {
	newDefinition := func() *QueryPublicationDefinition {
		return &QueryPublicationDefinition{
			Version: QueryPublicationVersion,
			ID:      "f6fc634f-d5c5-4d6c-808f-e99117f04fb3",
			SQL:     "select t.id from t",
			Sources: []QueryPublicationSource{{
				Name: "t", LogicalID: 1, PhysicalID: 2,
				Columns: []QueryPublicationColumn{{Name: "id", Sequence: 3}},
			}},
			Columns: []QueryPublicationColumn{{Name: "id"}},
		}
	}
	encode := func(d *QueryPublicationDefinition) string {
		t.Helper()
		raw, err := json.Marshal(d)
		require.NoError(t, err)
		return string(raw)
	}
	data := newDefinition()
	for _, tc := range []struct {
		name   string
		change func(*QueryPublicationDefinition)
		valid  bool
	}{
		{"same", func(*QueryPublicationDefinition) {}, true},
		{"truncate", func(d *QueryPublicationDefinition) { d.Sources[0].PhysicalID++ }, true},
		{"alter copy", func(d *QueryPublicationDefinition) {
			d.Sources[0].PhysicalID++
			d.Sources[0].Columns[0].Sequence++
		}, true},
		{"same physical table with different column", func(d *QueryPublicationDefinition) {
			d.Sources[0].Columns[0].Sequence++
		}, false},
		{"recreated publication", func(d *QueryPublicationDefinition) {
			d.ID = "f6fc634f-d5c5-4d6c-808f-e99117f04fb4"
		}, false},
		{"changed SQL", func(d *QueryPublicationDefinition) { d.SQL += " where 1=0" }, false},
		{"changed author settings", func(d *QueryPublicationDefinition) { d.SQLMode = "MATRIXONE_NATIVE" }, false},
		{"changed output contract", func(d *QueryPublicationDefinition) { d.Columns[0].Type.NotNullable = true }, false},
		{"changed source column", func(d *QueryPublicationDefinition) {
			d.Sources[0].PhysicalID++
			d.Sources[0].Columns[0].Type.Id = int32(types.T_int32)
		}, false},
		{"different logical table", func(d *QueryPublicationDefinition) { d.Sources[0].LogicalID++ }, false},
		{"missing physical table", func(d *QueryPublicationDefinition) { d.Sources[0].PhysicalID = 0 }, false},
		{"invalid table", func(d *QueryPublicationDefinition) { d.Sources[0].LogicalID = InvalidQueryPublicationTable }, false},
		{"invalid column", func(d *QueryPublicationDefinition) {
			d.Sources[0].Columns[0].Sequence = InvalidQueryPublicationColumn
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			authority := newDefinition()
			tc.change(authority)
			gotData, gotAuthority := MatchQueryPublicationReadDefinitions(encode(data), encode(authority))
			if tc.valid {
				require.Equal(t, data, gotData)
				require.Equal(t, authority, gotAuthority)
			} else {
				require.Nil(t, gotData)
				require.Nil(t, gotAuthority)
			}
		})
	}
	invalid := newDefinition()
	invalid.Sources[0].Columns[0].Sequence = InvalidQueryPublicationColumn
	gotData, gotAuthority := MatchQueryPublicationReadDefinitions(encode(invalid), encode(invalid))
	require.Nil(t, gotData)
	require.Nil(t, gotAuthority)
}
