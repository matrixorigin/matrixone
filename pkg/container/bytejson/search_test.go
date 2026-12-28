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

package bytejson

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func mustSearchPath(t *testing.T, text string) *Path {
	t.Helper()
	path, err := ParseJsonPath(text)
	require.NoError(t, err)
	return &path
}

func exactSearchMatcher(want string) func([]byte) (bool, error) {
	return func(value []byte) (bool, error) {
		return bytes.Equal(value, []byte(want)), nil
	}
}

func (bj ByteJson) testSearchStringPaths(ctx context.Context, paths []*Path, match func([]byte) (bool, error), stop bool, maxBytes int) ([]string, error) {
	locations, _, release, err := bj.searchStringPaths(ctx, paths, match, stop, maxBytes, nil)
	if release != nil {
		release()
	}
	return locations, err
}

func TestSearchStringPathsReportsCompleteLocations(t *testing.T) {
	document, err := ParseFromByteSlice([]byte(
		`{"a":["x","x"],"one potato":{"x":"x"},"n":1,"bool":true,"null":null,"nested":[{"x":"x"}]}`,
	))
	require.NoError(t, err)

	paths := []*Path{
		mustSearchPath(t, "$.a[*]"),
		mustSearchPath(t, `$."one potato".x`),
		mustSearchPath(t, `$**.x`),
	}
	got, err := document.testSearchStringPaths(
		context.Background(), paths, exactSearchMatcher("x"), false, 4096)
	require.NoError(t, err)
	require.Equal(t, []string{
		"$.a[0]",
		"$.a[1]",
		`$."one potato".x`,
		"$.nested[0].x",
	}, got)

	got, err = document.testSearchStringPaths(
		context.Background(), paths, exactSearchMatcher("x"), true, 4096)
	require.NoError(t, err)
	require.Equal(t, []string{"$.a[0]"}, got)
}

func TestSearchStringPathsIgnoresNonStringLeavesAndKeys(t *testing.T) {
	document, err := ParseFromByteSlice([]byte(
		`{"x":"no-key-match","s":"1","n":1,"b":true,"z":null,"a":["1",1]}`,
	))
	require.NoError(t, err)

	got, err := document.testSearchStringPaths(
		context.Background(),
		[]*Path{NewRecursiveSearchPath()},
		exactSearchMatcher("1"),
		false,
		4096,
	)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"$.s", "$.a[0]"}, got)
}

func TestSearchStringPathsBoundsAndCancellation(t *testing.T) {
	document, err := ParseFromByteSlice([]byte(`["x","x","x"]`))
	require.NoError(t, err)
	path := mustSearchPath(t, "$[*]")

	_, err = document.testSearchStringPaths(
		context.Background(), []*Path{path}, exactSearchMatcher("x"), false, len("$[0]")-1)
	require.ErrorContains(t, err, "byte limit")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = document.testSearchStringPaths(
		ctx, []*Path{path}, exactSearchMatcher("x"), false, 4096)
	require.ErrorIs(t, err, context.Canceled)
}

func TestSearchStringPathsSearchesSelectedSubtrees(t *testing.T) {
	document, err := ParseFromByteSlice([]byte(`{"a":{"b":"x","arr":["x",{"c":"x"}]},"other":"x"}`))
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		paths []string
		want  []string
	}{
		{"object", []string{"$.a"}, []string{"$.a.b", "$.a.arr[0]", "$.a.arr[1].c"}},
		{"array", []string{"$.a.arr"}, []string{"$.a.arr[0]", "$.a.arr[1].c"}},
		{"root", []string{"$"}, []string{"$.a.b", "$.a.arr[0]", "$.a.arr[1].c", "$.other"}},
		{"overlap", []string{"$.a", "$.a.arr", "$.a.arr[1].c"}, []string{"$.a.b", "$.a.arr[0]", "$.a.arr[1].c"}},
		{"recursive path", []string{"$**.arr"}, []string{"$.a.arr[0]", "$.a.arr[1].c"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			paths := make([]*Path, 0, len(tc.paths))
			for _, path := range tc.paths {
				paths = append(paths, mustSearchPath(t, path))
			}
			got, err := document.testSearchStringPaths(context.Background(), paths, exactSearchMatcher("x"), false, 4096)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestSearchStringPathsOnlyIndexesActualArrays(t *testing.T) {
	for _, tc := range []struct {
		document string
		want     []string
	}{
		{document: `"x"`},
		{document: `{"a":"x"}`},
		{document: `["x"]`, want: []string{"$[0]"}},
	} {
		doc, err := ParseFromByteSlice([]byte(tc.document))
		require.NoError(t, err)
		for _, filter := range []string{"$[0]", "$[last]", "$[0 to 1]", "$[*]"} {
			found, err := doc.testSearchStringPaths(t.Context(), []*Path{mustSearchPath(t, filter)}, exactSearchMatcher("x"), false, 4096)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.want, found, "%s on %s", filter, tc.document)
		}
	}
}

func TestSearchStringPathsRoundTripsKeys(t *testing.T) {
	for _, tc := range []struct {
		document string
		wantPath string
	}{
		{`{"\u0001":"x"}`, `$."\u0001"`},
		{`{"🧪":"x"}`, `$."🧪"`},
		{`{"字":"x"}`, `$.字`},
		{`{"你":"x"}`, `$."你"`},
		{`{"℘":"x"}`, `$.℘`},
		{`{"a·b":"x"}`, `$.a·b`},
		{`{"à":"x"}`, `$."à"`},
		{`{"Å":"x"}`, `$."Å"`},
		{`{"a\"b":"x"}`, `$."a\"b"`},
	} {
		doc, err := ParseFromByteSlice([]byte(tc.document))
		require.NoError(t, err)
		found, err := doc.testSearchStringPaths(t.Context(), []*Path{NewRecursiveSearchPath()}, exactSearchMatcher("x"), false, 4096)
		require.NoError(t, err)
		require.Equal(t, []string{tc.wantPath}, found)
		legacy, err := ParseJsonPath(found[0])
		require.NoError(t, err)
		value, exists := doc.QuerySimpleNoWrap(&legacy)
		require.True(t, exists)
		require.Equal(t, "x", string(value.GetString()))
	}
}

func TestSearchStringPathsVisitsRepeatedRecursiveStateOnce(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(strings.Repeat(`{"a":`, 12) + `"x"` + strings.Repeat("}", 12)))
	require.NoError(t, err)
	filter := mustSearchPath(t, "$"+strings.Repeat("**.a", 6))
	calls := 0
	found, err := doc.testSearchStringPaths(t.Context(), []*Path{filter}, func([]byte) (bool, error) {
		calls++
		return false, nil
	}, false, 4096)
	require.NoError(t, err)
	require.Empty(t, found)
	require.Equal(t, 1, calls)
}

func TestSearchStringPathsExplicitKeySyntax(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(`{"a/b":"x","🧪":"x","你":"x","℘":"x","a·b":"x","�🧪":"x","�\\ud800":"x"}`))
	require.NoError(t, err)
	for _, tc := range []struct {
		filter, want string
	}{
		{`$."a\/b"`, `$."a/b"`},
		{`$."\ud83e\uddea"`, `$."🧪"`},
		{`$."\ufffd\ud83e\uddea"`, `$."�🧪"`},
		{`$."�\\ud800"`, `$."�\\ud800"`},
		{`$.你`, `$."你"`},
		{`$.℘`, `$.℘`},
		{`$.a·b`, `$.a·b`},
	} {
		path, err := ParseSearchPath(t.Context(), tc.filter)
		require.NoError(t, err)
		found, err := doc.testSearchStringPaths(t.Context(), []*Path{&path}, exactSearchMatcher("x"), false, 4096)
		require.NoError(t, err)
		require.Equal(t, []string{tc.want}, found)
		legacy, err := ParseJsonPath(found[0])
		require.NoError(t, err)
		value, exists := doc.QuerySimpleNoWrap(&legacy)
		require.True(t, exists)
		require.Equal(t, "x", string(value.GetString()))
	}
	for _, invalid := range []string{`$.🧪`, `$.·ab`, `$."\ud800"`, `$."\udfff"`, `$."truncated\`} {
		_, err = ParseSearchPath(t.Context(), invalid)
		require.ErrorContains(t, err, "invalid json path")
	}
	for _, invalid := range []string{`$."\ud800"`, `$."\udfff"`} {
		_, err = ParseJsonPath(invalid)
		require.ErrorContains(t, err, "invalid json path")
	}
}

func TestJSONPathPreservesTrailingUnicodeSpaceInLegacyKey(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(`{"a":"plain","a\u2003":"spaced"}`))
	require.NoError(t, err)
	path, err := ParseJsonPath("$.a\u2003")
	require.NoError(t, err)
	value, exists := doc.QuerySimpleNoWrap(&path)
	require.True(t, exists)
	require.Equal(t, "spaced", string(value.GetString()))

	_, err = ParseSearchPath(t.Context(), "$.a\u2003")
	require.ErrorContains(t, err, "invalid json path")
}

func TestJSONSearchAndLegacyPathKeepDistinctKeySemantics(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(`{"a\u00a0":"search","a\ufffd":"legacy"}`))
	require.NoError(t, err)
	rawPath := "$.a\u00a0"

	legacy, err := ParseJsonPath(rawPath)
	require.NoError(t, err)
	value, exists := doc.QuerySimpleNoWrap(&legacy)
	require.True(t, exists)
	require.Equal(t, "legacy", string(value.GetString()))

	_, err = ParseSearchPath(t.Context(), rawPath)
	require.ErrorContains(t, err, "invalid json path")
	found, err := doc.testSearchStringPaths(t.Context(), []*Path{mustSearchPath(t, `$."a "`)}, exactSearchMatcher("search"), false, 4096)
	require.NoError(t, err)
	require.Equal(t, []string{`$."a "`}, found)
	returned, err := ParseJsonPath(found[0])
	require.NoError(t, err)
	value, exists = doc.QuerySimpleNoWrap(&returned)
	require.True(t, exists)
	require.Equal(t, "search", string(value.GetString()))
}

func TestSearchStringPathsEncodedLimit(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(`["x","x"]`))
	require.NoError(t, err)
	paths := []*Path{NewRecursiveSearchPath()}
	match := exactSearchMatcher("x")
	exactSize := 1 + headerSize + 2*(valEntrySize+1+len("$[0]"))
	locations, err := doc.testSearchStringPaths(t.Context(), paths, match, false, exactSize)
	require.NoError(t, err)
	var encoded []byte
	found, err := doc.WriteSearchStringPaths(t.Context(), paths, match, false, exactSize, nil, func(size int, write func([]byte) error) error {
		encoded = make([]byte, size)
		return write(encoded)
	})
	require.NoError(t, err)
	require.True(t, found)
	want, err := CreateByteJSON([]any{"$[0]", "$[1]"})
	require.NoError(t, err)
	wantBytes, err := want.Marshal()
	require.NoError(t, err)
	require.Equal(t, wantBytes, encoded)
	require.Len(t, encoded, exactSize)
	require.Equal(t, []string{"$[0]", "$[1]"}, locations)

	_, err = doc.testSearchStringPaths(t.Context(), paths, match, false, exactSize-1)
	require.ErrorContains(t, err, "byte limit")
	locations, err = doc.testSearchStringPaths(t.Context(), paths, match, true, 1+1+len("$[0]"))
	require.NoError(t, err)
	require.Equal(t, []string{"$[0]"}, locations)
}

func TestSearchStringPathsLargeValidResult(t *testing.T) {
	const count = (1 << 20) + 1
	doc, err := ParseFromByteSlice([]byte("[" + strings.Repeat(`"x",`, count-1) + `"x"]`))
	require.NoError(t, err)
	var encoded []byte
	found, err := doc.WriteSearchStringPaths(t.Context(), []*Path{NewRecursiveSearchPath()}, exactSearchMatcher("x"), false, 32<<20, nil, func(size int, write func([]byte) error) error {
		encoded = make([]byte, size)
		return write(encoded)
	})
	require.NoError(t, err)
	require.True(t, found)
	var decoded ByteJson
	require.NoError(t, decoded.Unmarshal(encoded))
	require.Equal(t, count, decoded.GetElemCnt())
	require.Equal(t, "$[1048576]", string(decoded.GetArrayElem(count-1).GetString()))
}

func TestSearchStringPathsReleasesReservedCapacity(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(`["x","x"]`))
	require.NoError(t, err)
	paths := []*Path{NewRecursiveSearchPath()}
	var reserved uint64
	reserve := func(size uint64) (func(), error) {
		reserved += size
		return func() { reserved -= size }, nil
	}
	writeErr := errors.New("writer failed")
	write := func(int, func([]byte) error) error {
		require.Positive(t, reserved)
		return writeErr
	}
	found, err := doc.WriteSearchStringPaths(t.Context(), paths, exactSearchMatcher("x"), false, 4096, reserve, write)
	require.ErrorIs(t, err, writeErr)
	require.False(t, found)
	require.Zero(t, reserved)

	found, err = doc.WriteSearchStringPaths(t.Context(), paths, exactSearchMatcher("x"), false, 10, reserve, write)
	require.ErrorContains(t, err, "byte limit")
	require.False(t, found)
	require.Zero(t, reserved)
}

func TestSearchStringPathsRendersOnlyMatchedLocations(t *testing.T) {
	const key = "a\x01\n\\\"☃"
	const location = `$."a\u0001\n\\\"☃"[0]`
	doc, err := CreateByteJSON(map[string]any{key: []any{"x"}})
	require.NoError(t, err)
	paths := []*Path{NewRecursiveSearchPath()}
	var reservations []uint64
	var outstanding uint64
	reserve := func(size uint64) (func(), error) {
		reservations = append(reservations, size)
		outstanding += size
		return func() { outstanding -= size }, nil
	}
	var result []byte
	write := func(size int, encode func([]byte) error) error {
		result = make([]byte, size)
		return encode(result)
	}

	found, err := doc.WriteSearchStringPaths(t.Context(), paths, exactSearchMatcher("missing"), true, len(location)-1, reserve, write)
	require.NoError(t, err)
	require.False(t, found)
	require.Equal(t, []uint64{4096}, reservations, "only traversal storage")
	require.Zero(t, outstanding)
	reservations = nil
	require.Nil(t, result)

	found, err = doc.WriteSearchStringPaths(t.Context(), paths, exactSearchMatcher("x"), true, len(location)-1, reserve, write)
	require.ErrorContains(t, err, "byte limit")
	require.False(t, found)
	require.Equal(t, []uint64{4096}, reservations, "only traversal storage")
	require.Zero(t, outstanding)
	reservations = nil

	found, err = doc.WriteSearchStringPaths(t.Context(), paths, exactSearchMatcher("x"), true, 4096, reserve, write)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, reservations, 2)
	require.Equal(t, []uint64{4096, uint64(len(location))}, reservations)
	require.Zero(t, outstanding)
	var decoded ByteJson
	require.NoError(t, decoded.Unmarshal(result))
	require.Equal(t, location, string(decoded.GetString()))
}

func TestSearchStringPathsCancelAfterFirstMatch(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(`["x","x"]`))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var retained uint64
	reserve := func(n uint64) (func(), error) {
		retained += n
		return func() { retained -= n }, nil
	}
	calls := 0
	match := func([]byte) (bool, error) { calls++; cancel(); return true, nil }
	found, err := doc.WriteSearchStringPaths(ctx, []*Path{NewRecursiveSearchPath()}, match, false, 4096, reserve,
		func(int, func([]byte) error) error { t.Fatal("partial result after cancellation"); return nil })
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, found)
	require.Equal(t, 1, calls)
	require.Zero(t, retained)
}

func TestSearchStringPathsCancelOnLastNonmatch(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(`"x"`))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	found, err := doc.WriteSearchStringPaths(ctx, []*Path{mustSearchPath(t, "$")},
		func([]byte) (bool, error) { cancel(); return false, nil }, true, 4096, nil,
		func(int, func([]byte) error) error { t.Fatal("unexpected result"); return nil })
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, found)
}
