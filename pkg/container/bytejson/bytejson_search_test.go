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

package bytejson

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func mustParseSearchPaths(t *testing.T, raw ...string) []*Path {
	t.Helper()
	paths := make([]*Path, len(raw))
	for i, s := range raw {
		p, err := ParseJsonPath(s)
		require.NoError(t, err, s)
		paths[i] = &p
	}
	return paths
}

func TestByteJsonSearchTraversalAndOrder(t *testing.T) {
	doc, err := ParseFromString(`["abc", [{"k": "10", "m": 10, "b": true, "n": null}, "def"], {"x": "abc"}, {"y": "bcd"}]`)
	require.NoError(t, err)

	exact := func(want string) func([]byte) (bool, error) {
		return func(v []byte) (bool, error) {
			return string(v) == want, nil
		}
	}
	contains := func(sub string) func([]byte) (bool, error) {
		return func(v []byte) (bool, error) {
			return bytes.Contains(v, []byte(sub)), nil
		}
	}

	// Whole-document 'one' short-circuits on the first matching string.
	visited := 0
	locs, err := doc.Search(nil, true, func(v []byte) (bool, error) {
		visited++
		return string(v) == "abc", nil
	}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$[0]"}, locs)
	require.Equal(t, 1, visited)

	// Whole-document 'all' follows deterministic traversal order.
	locs, err = doc.Search(nil, false, exact("abc"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$[0]", "$[2].x"}, locs)

	// Non-string values (numbers, booleans, JSON null) and object keys are never matched.
	for _, nonMatch := range []string{"k", "x", "y", "true", "null"} {
		locs, err = doc.Search(nil, false, exact(nonMatch), nil)
		require.NoError(t, err)
		require.Empty(t, locs, nonMatch)
	}
	// String "10" matches; integer 10 at "m" does not.
	locs, err = doc.Search(nil, false, exact("10"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$[1][0].k"}, locs)

	// Root scalar string and root non-string scalar.
	rootStr, err := ParseFromString(`"hello"`)
	require.NoError(t, err)
	locs, err = rootStr.Search(nil, true, exact("hello"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$"}, locs)

	rootNum, err := ParseFromString(`42`)
	require.NoError(t, err)
	locs, err = rootNum.Search(nil, false, exact("42"), nil)
	require.NoError(t, err)
	require.Empty(t, locs)

	// Nil match callback returns empty without panic.
	locs, err = doc.Search(nil, false, nil, nil)
	require.NoError(t, err)
	require.Empty(t, locs)

	// Subtree path filters + overlapping deduplication.
	paths := mustParseSearchPaths(t, "$", "$[2]", "$[2].x", "$[*]", "$[0 to 2]", "$[last-1]")
	locs, err = doc.Search(paths, false, contains("a"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$[0]", "$[2].x"}, locs)

	// Duplicate exact match collapsed to single string result.
	singleObj, err := ParseFromString(`{"a": {"a": "hit"}}`)
	require.NoError(t, err)
	locs, err = singleObj.Search(mustParseSearchPaths(t, "$**.a", "$", "$.a", "$.a.a"), false, exact("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.a.a"}, locs)
	res := BuildJSONSearchResult(locs)
	require.Equal(t, TpCodeString, res.Type)
	require.Equal(t, `"$.a.a"`, res.String())

	// Multi-match builds a JSON array of location strings; empty returns Null.
	multiRes := BuildJSONSearchResult([]string{"$[0]", "$[2].x"})
	require.Equal(t, TpCodeArray, multiRes.Type)
	require.Equal(t, `["$[0]", "$[2].x"]`, multiRes.String())
	require.True(t, BuildJSONSearchResult(nil).IsNull())
}

func TestByteJsonSearchPathFeaturesAndAutowrap(t *testing.T) {
	doc, err := ParseFromString(`{
		"a": ["v1", "v2", "v3"],
		"b": {"c": {"target": "hit1"}, "d": [{"target": "hit2"}]},
		"z": "hit3"
	}`)
	require.NoError(t, err)
	prefix := func(p string) func([]byte) (bool, error) {
		return func(v []byte) (bool, error) {
			return bytes.HasPrefix(v, []byte(p)), nil
		}
	}

	// Range and last-N selectors.
	locs, err := doc.Search(mustParseSearchPaths(t, "$.a[1 to 2]"), false, prefix("v"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.a[1]", "$.a[2]"}, locs)

	locs, err = doc.Search(mustParseSearchPaths(t, "$.a[last-1]"), false, prefix("v"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.a[1]"}, locs)

	// Out-of-bounds and runtime-empty mixed-origin ranges match nothing.
	locs, err = doc.Search(mustParseSearchPaths(t, "$.a[9]", "$.a[last-9]", "$.a[2 to last-1]", "$.missing"), false, prefix("v"), nil)
	require.NoError(t, err)
	require.Empty(t, locs)

	// Empty array with range.
	emptyArr, err := ParseFromString(`[]`)
	require.NoError(t, err)
	locs, err = emptyArr.Search(mustParseSearchPaths(t, "$[0 to 1]", "$[0]", "$[*]"), false, prefix(""), nil)
	require.NoError(t, err)
	require.Empty(t, locs)

	// Wildcard object keys and recursive descent.
	locs, err = doc.Search(mustParseSearchPaths(t, "$.b.*"), false, prefix("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.b.c.target", "$.b.d[0].target"}, locs)

	locs, err = doc.Search(mustParseSearchPaths(t, "$**.target"), false, prefix("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.b.c.target", "$.b.d[0].target"}, locs)

	// Multiple recursive descents remain linear and deduplicated.
	locs, err = doc.Search(mustParseSearchPaths(t, "$**.b**.target"), false, prefix("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.b.c.target", "$.b.d[0].target"}, locs)

	// F1: MySQL 8.0 JSON_SEARCH disables non-array autowrap (auto_wrap=false).
	nonArrObj, err := ParseFromString(`{"a": "hit"}`)
	require.NoError(t, err)
	for _, p := range []string{"$[0].a", "$.a[last]", "$[0 to 1].a", "$**[0]", "$[0]", "$[last]", "$[0 to 1]", "$[*].a", "$.a.key", "$.a.*"} {
		locs, err = nonArrObj.Search(mustParseSearchPaths(t, p), false, prefix("hit"), nil)
		require.NoError(t, err, p)
		require.Empty(t, locs, "non-array path %s must not auto-wrap", p)
	}
	arrDoc, err := ParseFromString(`["hit"]`)
	require.NoError(t, err)
	locs, err = arrDoc.Search(mustParseSearchPaths(t, "$[0]"), true, prefix("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$[0]"}, locs)

	// Nil path element in slice is ignored safely.
	locs, err = doc.Search([]*Path{nil, mustParseSearchPaths(t, "$.z")[0]}, true, prefix("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.z"}, locs)

	// Stop-after-first short-circuits across multiple path filters and inside wildcards/ranges/double-star.
	locs, err = doc.Search(mustParseSearchPaths(t, "$.z", "$.a"), true, prefix("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.z"}, locs)

	locs, err = doc.Search(mustParseSearchPaths(t, "$.a[0 to 2]", "$.z"), true, prefix("v"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.a[0]"}, locs)

	locs, err = doc.Search(mustParseSearchPaths(t, "$**.target", "$.z"), true, prefix("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.b.c.target"}, locs)

	// Overlapping leaf string deduplication via seenLocations and subtree skip via scannedSubtrees.
	locs, err = doc.Search(mustParseSearchPaths(t, "$.z", "$.z"), false, prefix("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.z"}, locs)

	locs, err = doc.Search(mustParseSearchPaths(t, "$.b.c", "$.b", "$"), false, prefix("hit"), nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.b.c.target", "$.b.d[0].target", "$.z"}, locs)
}

func TestByteJsonSearchLocationQuotingAndRoundTrip(t *testing.T) {
	doc, err := ParseFromString(`{
		"simple": "hit",
		"_under$1": "hit",
		"one potato": "hit",
		"a.b": "hit",
		"": "hit",
		"0lead": "hit",
		"q\"u\\ote": "hit",
		"line\nbreak": "hit",
		"中文": "hit",
		"×": "hit",
		"😀": "hit",
		"à": "hit",
		"Ⅰ": "hit",
		"a\u0301": "hit",
		"\u0301": "hit",
		"a\u200cb": "hit",
		"\u00a0": "hit"
	}`)
	require.NoError(t, err)

	locs, err := doc.Search(nil, false, func(v []byte) (bool, error) {
		return string(v) == "hit", nil
	}, nil)
	require.NoError(t, err)

	want := map[string]bool{
		`$.simple`:         true,
		`$._under$1`:       true,
		`$."one potato"`:   true,
		`$."a.b"`:          true,
		`$.""`:             true,
		`$."0lead"`:        true,
		`$."q\"u\\ote"`:    true,
		`$."line\nbreak"`:  true,
		`$.中文`:             true,
		`$."×"`:            true,
		`$."😀"`:            true,
		`$.à`:              true,
		`$.Ⅰ`:              true,
		"$.a\u0301":        true,
		"$." + `"\u0301"`:  false, // JSON serializer preserves valid UTF-8 combining mark inside quotes
		`$."` + "\u0301\"": true,
		"$.a\u200cb":       true,
		`$."` + "\u00a0\"": true,
	}
	delete(want, "$."+`"\u0301"`)
	require.Len(t, locs, len(want))
	for _, loc := range locs {
		require.True(t, want[loc], "unexpected location %q", loc)
		if loc == `$.à` || loc == `$.Ⅰ` {
			// General ParseJsonPath treats UTF-8 continuation bytes 0x85/0xA0 as
			// space; JSON_SEARCH's codepoint-exact path parser is verified
			// end-to-end in function and embed tests.
			continue
		}
		parsed, parseErr := ParseJsonPath(loc)
		require.NoError(t, parseErr, loc)
		extracted, exists := doc.QuerySimpleWithExists([]*Path{&parsed})
		require.True(t, exists, loc)
		require.Equal(t, `"hit"`, extracted.String(), loc)
	}
}

func TestByteJsonSearchCancellationAndMatchError(t *testing.T) {
	// Nested object/array large enough to exercise periodic checkCancel.
	var sb strings.Builder
	sb.WriteByte('[')
	for i := 0; i < 300; i++ {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(`"item"`)
	}
	sb.WriteByte(']')
	doc, err := ParseFromString(sb.String())
	require.NoError(t, err)

	cancelErr := errors.New("cancelled")
	calls := 0
	_, err = doc.Search(nil, false, func(v []byte) (bool, error) {
		return false, nil
	}, func() error {
		calls++
		if calls >= 2 {
			return cancelErr
		}
		return nil
	})
	require.ErrorIs(t, err, cancelErr)

	matchErr := errors.New("match failure")
	_, err = doc.Search(nil, false, func(v []byte) (bool, error) {
		return false, matchErr
	}, nil)
	require.ErrorIs(t, err, matchErr)

	// Cancellation and match error propagation through seekPath branches.
	nested, err := ParseFromString(`{"a": [{"x": "hit"}], "b": {"x": "hit"}}`)
	require.NoError(t, err)
	for _, p := range []string{"$**.x", "$.*", "$.a[*]", "$.a[0 to 0]"} {
		_, err = nested.Search(mustParseSearchPaths(t, p), false, func(v []byte) (bool, error) {
			return false, matchErr
		}, nil)
		require.ErrorIs(t, err, matchErr, p)

		_, err = nested.Search(mustParseSearchPaths(t, p), false, func(v []byte) (bool, error) {
			return false, nil
		}, func() error {
			return cancelErr
		})
		require.ErrorIs(t, err, cancelErr, p)
	}
}

func TestByteJsonSearchBoundedTraversalSpaceAndIncrementalDepth(t *testing.T) {
	buildWideArray := func(n int) ByteJson {
		var sb strings.Builder
		sb.WriteByte('[')
		for i := 0; i < n; i++ {
			if i > 0 {
				sb.WriteByte(',')
			}
			sb.WriteString(`{"a":"no"}`)
		}
		sb.WriteByte(']')
		doc, err := ParseFromString(sb.String())
		require.NoError(t, err)
		return doc
	}

	// F5(a) + R2-F5: Wide no-match document under wildcard, single-**, and multi-**
	// filters must stay width-independent (zero per-node visited map growth) in both
	// 'all' and 'one' modes.
	smallDoc := buildWideArray(50)
	wideDoc := buildWideArray(1000)
	neverMatch := func(v []byte) (bool, error) {
		return bytes.Equal(v, []byte("yes")), nil
	}
	for _, pathStr := range []string{"$[*]", "$**.missing", "$**.a**.missing", "$**.a**.b**.missing"} {
		paths := mustParseSearchPaths(t, pathStr)
		for _, stopFirst := range []bool{false, true} {
			allocsSmall := testing.AllocsPerRun(5, func() {
				locs, err := smallDoc.Search(paths, stopFirst, neverMatch, nil)
				require.NoError(t, err)
				require.Empty(t, locs)
			})
			allocsWide := testing.AllocsPerRun(5, func() {
				locs, err := wideDoc.Search(paths, stopFirst, neverMatch, nil)
				require.NoError(t, err)
				require.Empty(t, locs)
			})
			require.LessOrEqual(t, allocsWide, allocsSmall+1, "path %s (one=%v) allocations must not scale with wide no-match width (small=%v wide=%v)", pathStr, stopFirst, allocsSmall, allocsWide)
			require.LessOrEqual(t, allocsWide, 4.0, "path %s (one=%v) wide no-match should have bounded O(1) allocs", pathStr, stopFirst)
		}
	}

	// Multi-** correctness, deduplication, wildcard/index/range legs, deep chains, and >=64-leg paths.
	multiDoc, err := ParseFromString(`{
		"a": {
			"a": {"b": "hit1"},
			"b": [{"c": "hit2"}, {"b": "hit3"}],
			"emptyObj": {},
			"emptyArr": []
		},
		"x": [{"a": {"b": "hit4"}}]
	}`)
	require.NoError(t, err)
	hitPrefix := func(v []byte) (bool, error) {
		return bytes.HasPrefix(v, []byte("hit")), nil
	}
	locs, err := multiDoc.Search(mustParseSearchPaths(t, "$**.a**.b"), false, hitPrefix, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.a.a.b", "$.a.b[0].c", "$.a.b[1].b", "$.x[0].a.b"}, locs)

	locs, err = multiDoc.Search(mustParseSearchPaths(t, "$**.a**.b"), true, hitPrefix, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.a.a.b"}, locs)

	locs, err = multiDoc.Search(mustParseSearchPaths(t, "$**[*].b", "$**[0 to 1].b", "$**[last].b", "$**.*.b"), false, hitPrefix, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$.a.b[1].b", "$.a.a.b", "$.a.b[0].c", "$.x[0].a.b"}, locs)

	// Deep repeated-key chain with 3 ** legs finishes linearly with zero exponential backtracking.
	deepChain, err := ParseFromString(strings.Repeat(`{"a":`, 25) + `"hit"` + strings.Repeat(`}`, 25))
	require.NoError(t, err)
	locs, err = deepChain.Search(mustParseSearchPaths(t, "$**.a**.a**.a"), false, func(v []byte) (bool, error) {
		return string(v) == "hit", nil
	}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$" + strings.Repeat(".a", 25)}, locs)

	// >= 64-leg ** path exercises multi-word NFA bitset slab (both no-match and positive cross-word match).
	longPath := "$" + strings.Repeat(".a", 65) + "**.missing"
	locs, err = deepChain.Search(mustParseSearchPaths(t, longPath), false, neverMatch, nil)
	require.NoError(t, err)
	require.Empty(t, locs)

	deepMultiWordDoc, err := ParseFromString(strings.Repeat(`{"a":`, 68) + `{"x":"hit"}` + strings.Repeat(`}`, 68))
	require.NoError(t, err)
	longMatchPath := "$" + strings.Repeat(".a", 65) + "**.x"
	locs, err = deepMultiWordDoc.Search(mustParseSearchPaths(t, longMatchPath), false, func(v []byte) (bool, error) {
		return string(v) == "hit", nil
	}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$" + strings.Repeat(".a", 68) + ".x"}, locs)

	// F5(b): Exact depth boundary (pass at 100, fail at 101) enforced incrementally.
	atLimit, err := ParseFromString(strings.Repeat("[", JSONDocumentMaxNestingDepth) + `"hit"` + strings.Repeat("]", JSONDocumentMaxNestingDepth))
	require.NoError(t, err)
	locs, err = atLimit.Search(nil, true, func(v []byte) (bool, error) {
		return string(v) == "hit", nil
	}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$" + strings.Repeat("[0]", JSONDocumentMaxNestingDepth)}, locs)

	tooDeep, err := ParseFromString(strings.Repeat("[", JSONDocumentMaxNestingDepth+1) + `"hit"` + strings.Repeat("]", JSONDocumentMaxNestingDepth+1))
	require.NoError(t, err)
	_, err = tooDeep.Search(nil, false, func(v []byte) (bool, error) {
		return string(v) == "hit", nil
	}, nil)
	require.Error(t, err)
	require.True(t, IsJSONDocumentDepthError(err), err)

	// Path-guided traversal into over-limit container also enforces depth incrementally.
	deepPath := "$" + strings.Repeat("[0]", JSONDocumentMaxNestingDepth)
	_, err = tooDeep.Search(mustParseSearchPaths(t, deepPath), false, func(v []byte) (bool, error) {
		return string(v) == "hit", nil
	}, nil)
	require.Error(t, err)
	require.True(t, IsJSONDocumentDepthError(err), err)

	_, err = tooDeep.Search(mustParseSearchPaths(t, "$**.missing"), false, neverMatch, nil)
	require.Error(t, err)
	require.True(t, IsJSONDocumentDepthError(err), err)

	// 'one' short-circuits on the first string without descending into an
	// untouched over-limit sibling or wide tail.
	shortCircuitDoc, err := ParseFromString(
		`["hit",` + strings.Repeat("[", JSONDocumentMaxNestingDepth+5) + `"late"` + strings.Repeat("]", JSONDocumentMaxNestingDepth+5) + `]`,
	)
	require.NoError(t, err)
	visited := 0
	locs, err = shortCircuitDoc.Search(nil, true, func(v []byte) (bool, error) {
		visited++
		return string(v) == "hit", nil
	}, nil)
	require.NoError(t, err)
	require.Equal(t, []string{"$[0]"}, locs)
	require.Equal(t, 1, visited)

	// Mid-search cancellation exits promptly without visiting the full array.
	cancelErr := errors.New("mid-search cancelled")
	seen := 0
	_, err = wideDoc.Search(nil, false, func(v []byte) (bool, error) {
		seen++
		return false, nil
	}, func() error {
		if seen > 0 {
			return cancelErr
		}
		return nil
	})
	require.ErrorIs(t, err, cancelErr)
	require.Less(t, seen, 200, "cancellation must stop well before scanning all 1000 elements")

	// R3-F5: NFA sibling loops poll cancellation even when every sibling is skipped.
	abortErr := errors.New("nfa skipped-sibling cancel")
	cancelCalls := 0
	_, err = wideDoc.Search(mustParseSearchPaths(t, "$[1000]**.x"), false, neverMatch, func() error {
		cancelCalls++
		if cancelCalls >= 2 {
			return abortErr
		}
		return nil
	})
	require.ErrorIs(t, err, abortErr)
	require.Equal(t, 2, cancelCalls)

	var wideObjBuf strings.Builder
	wideObjBuf.WriteByte('{')
	for i := 0; i < 1000; i++ {
		if i > 0 {
			wideObjBuf.WriteByte(',')
		}
		fmt.Fprintf(&wideObjBuf, `"k%04d":"no"`, i)
	}
	wideObjBuf.WriteByte('}')
	wideObjDoc, err := ParseFromString(wideObjBuf.String())
	require.NoError(t, err)

	cancelCalls = 0
	_, err = wideObjDoc.Search(mustParseSearchPaths(t, "$.missing**.x"), false, neverMatch, func() error {
		cancelCalls++
		if cancelCalls >= 2 {
			return abortErr
		}
		return nil
	})
	require.ErrorIs(t, err, abortErr)
	require.Equal(t, 2, cancelCalls)
}

func TestParseSearchJsonPathRangeValidation(t *testing.T) {
	// MySQL 8.0.45 json_path.cc:465-474 rejects both descending numeric ranges
	// (start > end) and descending last-relative ranges (last-a to last-b with a < b).
	for _, invalid := range []string{
		`$[2 to 1]`,
		`$[1 to 0]`,
		`$.a[5 to 2]`,
		`$**.a[2 to 1].b`,
		`$[last to last-1]`,
		`$[last-1 to last-2]`,
	} {
		_, err := ParseSearchJsonPath(invalid)
		require.Error(t, err, "expected invalid JSON range path: %s", invalid)
	}

	// Equal endpoints, ascending ranges, and mixed-origin ranges remain valid.
	for _, valid := range []string{
		`$[0 to 0]`,
		`$[1 to 1]`,
		`$[0 to 2]`,
		`$[last to last]`,
		`$[last-1 to last-1]`,
		`$[last-2 to last-1]`,
		`$[0 to last]`,
		`$[1 to last-1]`,
		`$[2 to last-1]`,
		`$[last-1 to 1]`,
		`$[last-2 to 5]`,
		`$[last - 0 to last]`,
		`$[4294967295]`,
	} {
		_, err := ParseSearchJsonPath(valid)
		require.NoError(t, err, "expected valid JSON range path: %s", valid)
	}
}

func TestParseSearchJsonPathWhitespaceAndDelimiters(t *testing.T) {
	// MySQL 8.0.45 sql-common/json_path.cc:272-488 allows ASCII whitespace
	// (' ', '\t', '\n', '\r', '\v', '\f') around '$', legs, '[', ']', '*',
	// '-', and separating range endpoints from lowercase 'to'.
	arrDoc, err := ParseFromString(`["hit", "other"]`)
	require.NoError(t, err)
	objDoc, err := ParseFromString(`{"a": ["hit", "other"]}`)
	require.NoError(t, err)
	matchHit := func(v []byte) (bool, error) { return string(v) == "hit", nil }

	for _, tc := range []struct {
		name string
		doc  ByteJson
		path string
		want []string
	}{
		{"tab-before-to", arrDoc, "$[0\tto 1]", []string{"$[0]"}},
		{"tab-both-sides-of-to", arrDoc, "$[0\tto\t1]", []string{"$[0]"}},
		{"newline-cr-around-to", arrDoc, "$[0\nto\r1]", []string{"$[0]"}},
		{"crlf-vtab-around-to", arrDoc, "$[0\r\nto\v1]", []string{"$[0]"}},
		{"vtab-ff-around-to", arrDoc, "$[0\vto\f1]", []string{"$[0]"}},
		{"all-ascii-ws-in-range-and-last", arrDoc, " \t\n$\r[\vlast\t-\n1\fto\rlast\t]\r\n ", []string{"$[0]"}},
		{"tab-equal-range", arrDoc, "$[0\tto\n0]", []string{"$[0]"}},
		{"tab-mixed-0-to-last", arrDoc, "$[0\tto\nlast]", []string{"$[0]"}},
		{"tab-mixed-last-1-to-1", arrDoc, "$[last-1\tto\n1]", []string{"$[0]"}},
		{"ws-inside-single-index", arrDoc, "$[\t0\n]", []string{"$[0]"}},
		{"ws-inside-wildcard", arrDoc, "$[\v*\f]", []string{"$[0]"}},
		{"ws-around-member-and-bracket", objDoc, "\t$\n.\ra\v[\f0\tto\n1\r]\t", []string{"$.a[0]"}},
		{"ws-around-double-star", objDoc, "$ ** . a [ 0 \t to \n 1 ]", []string{"$.a[0]"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, parseErr := ParseSearchJsonPath(tc.path)
			require.NoError(t, parseErr, "path=%q", tc.path)
			locs, searchErr := tc.doc.Search([]*Path{&p}, true, matchHit, nil)
			require.NoError(t, searchErr, "path=%q", tc.path)
			require.Equal(t, tc.want, locs, "path=%q", tc.path)
		})
	}

	// Negative controls per MySQL 8.0.45 json_path.cc:
	// - mandatory ASCII whitespace before and after lowercase 'to'
	// - case-sensitive 'to' and 'last'
	// - non-whitespace control chars and Unicode NBSP rejected
	// - descending ranges with non-space ASCII whitespace still rejected
	// - malformed/unterminated indices, signs, uint32 overflow, split '**' rejected
	for _, invalid := range []string{
		"$[0to 1]",
		"$[0 to1]",
		"$[lastto 1]",
		"$[last-1to last]",
		"$[0 TO 1]",
		"$[0 To 1]",
		"$[0 tO 1]",
		"$[LAST]",
		"$[last to LAST]",
		"$[2\tto\n1]",
		"$[last\tto\nlast-1]",
		"$[last\t-\n1\vto\flast\r-\t2]",
		"$[0\x08to 1]",
		"$[0 to\x081]",
		"$[0\x00to 1]",
		"$[0\u00a0to 1]",
		"\u00a0$[0]",
		"$[0 to ]",
		"$[0 to]",
		"$[0 to",
		"$[0",
		"$[last",
		"$[last-",
		"$[last- ]",
		"$[0 to last-",
		"$[0 to last",
		"$[",
		"$[\t",
		"$[]",
		"$[*",
		"$[* to 1]",
		"$[+0]",
		"$[-1]",
		"$[4294967296]",
		"$[0foo]",
		"$[lastfoo]",
		"$* *.a",
		"$**\t\n",
	} {
		_, parseErr := ParseSearchJsonPath(invalid)
		require.Error(t, parseErr, "expected invalid JSON path: %q", invalid)
	}
}
