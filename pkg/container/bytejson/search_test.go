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
	got, err := document.SearchStringPaths(
		context.Background(), paths, exactSearchMatcher("x"), false, 100, 4096)
	require.NoError(t, err)
	require.Equal(t, []string{
		"$.a[0]",
		"$.a[1]",
		`$."one potato".x`,
		"$.nested[0].x",
	}, got)

	got, err = document.SearchStringPaths(
		context.Background(), paths, exactSearchMatcher("x"), true, 100, 4096)
	require.NoError(t, err)
	require.Equal(t, []string{"$.a[0]"}, got)
}

func TestSearchStringPathsIgnoresNonStringLeavesAndKeys(t *testing.T) {
	document, err := ParseFromByteSlice([]byte(
		`{"x":"no-key-match","s":"1","n":1,"b":true,"z":null,"a":["1",1]}`,
	))
	require.NoError(t, err)

	got, err := document.SearchStringPaths(
		context.Background(),
		[]*Path{NewRecursiveSearchPath()},
		exactSearchMatcher("1"),
		false,
		100,
		4096,
	)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"$.s", "$.a[0]"}, got)
}

func TestSearchStringPathsBoundsAndCancellation(t *testing.T) {
	document, err := ParseFromByteSlice([]byte(`["x","x","x"]`))
	require.NoError(t, err)
	path := mustSearchPath(t, "$[*]")

	_, err = document.SearchStringPaths(
		context.Background(), []*Path{path}, exactSearchMatcher("x"), false, 2, 4096)
	require.ErrorContains(t, err, "path-count limit")

	_, err = document.SearchStringPaths(
		context.Background(), []*Path{path}, exactSearchMatcher("x"), false, 100, len("$[0]")-1)
	require.ErrorContains(t, err, "byte limit")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = document.SearchStringPaths(
		ctx, []*Path{path}, exactSearchMatcher("x"), false, 100, 4096)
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
			got, err := document.SearchStringPaths(context.Background(), paths, exactSearchMatcher("x"), false, 100, 4096)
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
			found, err := doc.SearchStringPaths(t.Context(), []*Path{mustSearchPath(t, filter)}, exactSearchMatcher("x"), false, 100, 4096)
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
		{`{"你":"x"}`, `$.你`},
		{`{"à":"x"}`, `$.à`},
		{`{"Å":"x"}`, `$.Å`},
		{`{"a\"b":"x"}`, `$."a\"b"`},
	} {
		doc, err := ParseFromByteSlice([]byte(tc.document))
		require.NoError(t, err)
		found, err := doc.SearchStringPaths(t.Context(), []*Path{NewRecursiveSearchPath()}, exactSearchMatcher("x"), false, 100, 4096)
		require.NoError(t, err)
		require.Equal(t, []string{tc.wantPath}, found)
		value, exists := doc.QuerySimpleNoWrap(mustSearchPath(t, found[0]))
		require.True(t, exists)
		require.Equal(t, "x", string(value.GetString()))
	}
}

func TestSearchStringPathsVisitsRepeatedRecursiveStateOnce(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(strings.Repeat(`{"a":`, 12) + `"x"` + strings.Repeat("}", 12)))
	require.NoError(t, err)
	filter := mustSearchPath(t, "$"+strings.Repeat("**.a", 6))
	calls := 0
	found, err := doc.SearchStringPaths(t.Context(), []*Path{filter}, func([]byte) (bool, error) {
		calls++
		return false, nil
	}, false, 100, 4096)
	require.NoError(t, err)
	require.Empty(t, found)
	require.Equal(t, 1, calls)
}

func TestSearchStringPathsExplicitKeySyntax(t *testing.T) {
	doc, err := ParseFromByteSlice([]byte(`{"a/b":"x","🧪":"x","你":"x"}`))
	require.NoError(t, err)
	for _, tc := range []struct {
		filter, want string
	}{
		{`$."a\/b"`, `$."a/b"`},
		{`$."\ud83e\uddea"`, `$."🧪"`},
		{`$.你`, `$.你`},
	} {
		path, err := ParseSearchPath(tc.filter)
		require.NoError(t, err)
		found, err := doc.SearchStringPaths(t.Context(), []*Path{&path}, exactSearchMatcher("x"), false, 100, 4096)
		require.NoError(t, err)
		require.Equal(t, []string{tc.want}, found)
		value, exists := doc.QuerySimpleNoWrap(mustSearchPath(t, found[0]))
		require.True(t, exists)
		require.Equal(t, "x", string(value.GetString()))
	}
	for _, invalid := range []string{`$.🧪`, `$."\ud800"`, `$."\udfff"`, `$."truncated\`} {
		_, err = ParseSearchPath(invalid)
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

	_, err = ParseSearchPath("$.a\u2003")
	require.ErrorContains(t, err, "invalid json path")
}
