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

package xcall

import (
	"errors"
	"github.com/stretchr/testify/require"
	"testing"
)

// UsearchSearch must match XCUsearchSearch (cgo/xcall/xcall_usearch.h).
func TestUsearchSearchLayout(t *testing.T) {
	size, offsets := UsearchLayout()
	require.Equal(t, uintptr(72), size)
	require.Equal(t, map[string]uintptr{
		"index": 0, "filter": 8, "query_kind": 16, "filter_kind": 24,
		"exact": 32, "metric_kind": 40, "count": 48, "found": 56, "error": 64,
	}, offsets)
}

func TestUsearchSearchNeedsSlots(t *testing.T) {
	var s UsearchSearch
	_, err := UsearchFilteredSearch(&s, nil, nil, nil)
	require.ErrorContains(t, err, "needs result slots")
	_, err = UsearchFilteredSearch(&s, nil, make([]uint64, 2), make([]float32, 1))
	require.ErrorContains(t, err, "needs result slots")
}

// withFuncs runs fn with the loaded SDK's entry points changed by edit.
func withFuncs(t *testing.T, edit func(*sdkFuncs), fn func()) {
	mustLoad(t)
	saved := sdk.loaded.Load()
	changed := *saved
	edit(&changed)
	sdk.loaded.Store(&changed)
	defer sdk.loaded.Store(saved)
	fn()
}

func TestUsearchSearchWithoutTheSymbol(t *testing.T) {
	withFuncs(t, func(f *sdkFuncs) { f.usearchSearch = 0 }, func() {
		var s UsearchSearch
		_, err := UsearchFilteredSearch(&s, nil, make([]uint64, 1), make([]float32, 1))
		require.ErrorContains(t, err, "has no XCUsearch_FilteredSearch")
	})
}

// An SDK built with a different XCUsearchSearch refuses the call before it
// touches the struct.
func TestUsearchSearchLayoutMismatch(t *testing.T) {
	mustLoad(t)
	s := UsearchSearch{found: 7}
	size, _ := UsearchLayout()
	rc := callC(sdk.loaded.Load().usearchSearch, Ptr(&s), Int(size+8), Arg{}, Arg{}, Arg{})
	require.NotZero(t, int32(rc))
	require.Equal(t, uint64(7), s.found)
}

func TestReady(t *testing.T) {
	mustLoad(t)
	require.NoError(t, Ready())
	withFuncs(t, func(f *sdkFuncs) { f.usearchSearch = 0 }, func() {
		require.ErrorContains(t, Ready(), "has no XCUsearch_FilteredSearch")
	})

	saved := sdk.loaded.Load()
	sdk.loaded.Store(nil)
	sdk.mu.Lock()
	savedErr := sdk.err
	sdk.err = errors.New("no such file")
	sdk.mu.Unlock()
	defer func() {
		sdk.mu.Lock()
		sdk.err = savedErr
		sdk.mu.Unlock()
		sdk.loaded.Store(saved)
	}()
	require.ErrorContains(t, Ready(), "xcall sdk not loaded: no such file")
}

func TestUsearchWideResultsRequireWideSDK(t *testing.T) {
	withFuncs(t, func(f *sdkFuncs) { f.usearchSearch64 = 0 }, func() {
		var s UsearchSearch
		scores := []float64{123}
		_, err := UsearchFilteredSearch64(&s, nil, make([]uint64, 1), scores, false)
		require.ErrorContains(t, err, "has no XCUsearch_RankWithKernel64")
		require.Equal(t, 123.0, scores[0])
		_, err = UsearchFilteredSearch64(&s, nil, make([]uint64, 2), scores, false)
		require.ErrorContains(t, err, "needs result slots")
	})
}

func TestUsearchGetWithoutTheSymbol(t *testing.T) {
	withFuncs(t, func(f *sdkFuncs) { f.usearchGet = 0 }, func() {
		var s UsearchSearch
		s.Index = Ptr(&s).p
		require.ErrorContains(t, UsearchGet(&s, 1, make([]float32, 1)), "has no XCUsearch_Get")
	})
}
