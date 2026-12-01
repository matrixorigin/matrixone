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

package fileservice

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	transitionLargeCapacity = 1 << 20
	transitionSmallCapacity = 32 << 10
)

func openCapacityTransitionCache(t *testing.T, dir string, capacity int64) (*DiskCache, func()) {
	t.Helper()
	cache, err := NewDiskCache(t.Context(), dir, fscache.ConstCapacity(capacity), nil, false, nil, "")
	require.NoError(t, err)
	closeCache := sync.OnceFunc(func() { cache.Close(context.Background()) })
	t.Cleanup(closeCache)
	return cache, closeCache
}

func fillCapacityTransitionRange(t *testing.T, cache *DiskCache, path string, data []byte) {
	t.Helper()
	require.NoError(t, cache.Update(t.Context(), &IOVector{FilePath: path, Entries: []IOEntry{
		{Offset: 1, Size: int64(len(data)), Data: data},
	}}, false))
}

func readCapacityTransitionRange(t *testing.T, cache *DiskCache, path string, size int) IOEntry {
	t.Helper()
	vector := IOVector{FilePath: path, Entries: []IOEntry{{Offset: 1, Size: int64(size)}}}
	defer vector.Release()
	require.NoError(t, cache.Read(t.Context(), &vector))
	entry := vector.Entries[0]
	// The allocator owns Data until Release.
	return IOEntry{done: entry.done, Data: bytes.Clone(entry.Data)}
}

func TestDiskCacheCapacityTransition(t *testing.T) {
	probe := bytes.Repeat([]byte{0x5a}, 16<<10)
	checkSmall := func(t *testing.T, cache *DiskCache) {
		t.Helper()
		assert.EqualValues(t, transitionSmallCapacity, cache.cache.Capacity())
		fillCapacityTransitionRange(t, cache, "small-only", probe)
		entry := readCapacityTransitionRange(t, cache, "small-only", len(probe))
		if assert.True(t, entry.done, "small cache must admit a range") {
			assert.True(t, bytes.Equal(probe, entry.Data), "small cache returned wrong bytes")
		}
		assert.NoFileExists(t, cache.rangeStatePath, "small cache must not persist a range namespace")
	}
	t.Run("fresh-small", func(t *testing.T) {
		cache, _ := openCapacityTransitionCache(t, t.TempDir(), transitionSmallCapacity)
		checkSmall(t, cache)
	})
	t.Run("large-small-large", func(t *testing.T) {
		dir, backing := t.TempDir(), t.TempDir()
		paths := []string{"same", "deleted", "replaced"}
		// All three old blocks and the probe fit within the small cache.
		// Reducing capacity alone must not make the cold-read checks pass.
		old := bytes.Repeat([]byte{0x41}, 4<<10)
		next := bytes.Repeat([]byte{0x42}, len(old))
		writeObject := func(path string, data []byte) {
			t.Helper()
			require.NoError(t, os.WriteFile(filepath.Join(backing, path), append([]byte{0}, data...), 0600))
		}
		fillObject := func(cache *DiskCache, path string) {
			t.Helper()
			data, err := os.ReadFile(filepath.Join(backing, path))
			require.NoError(t, err)
			fillCapacityTransitionRange(t, cache, path, data[1:])
		}
		checkCold := func(cache *DiskCache, phase string) {
			t.Helper()
			for _, path := range paths {
				entry := readCapacityTransitionRange(t, cache, path, len(old))
				assert.Falsef(t, entry.done, "%s: prior range still visible for %q", phase, path)
			}
		}
		large, closeLarge := openCapacityTransitionCache(t, dir, transitionLargeCapacity)
		for _, path := range paths {
			writeObject(path, old)
			fillObject(large, path)
		}
		closeLarge()

		warm, closeWarm := openCapacityTransitionCache(t, dir, transitionLargeCapacity)
		for _, path := range paths {
			entry := readCapacityTransitionRange(t, warm, path, len(old))
			require.True(t, entry.done, "large reopen must be warm for %q", path)
			require.True(t, bytes.Equal(old, entry.Data), "large reopen returned wrong bytes for %q", path)
		}
		closeWarm()

		small, closeSmall := openCapacityTransitionCache(t, dir, transitionSmallCapacity)
		checkCold(small, "small reopen")
		checkSmall(t, small)
		require.NoError(t, small.DeletePaths(t.Context(), paths[1:]))
		require.NoError(t, os.Remove(filepath.Join(backing, "deleted")))
		writeObject("replaced", next)
		closeSmall()

		large, _ = openCapacityTransitionCache(t, dir, transitionLargeCapacity)
		checkCold(large, "large reopen after downgrade")
		assert.False(t, readCapacityTransitionRange(t, large, "small-only", len(probe)).done,
			"process-local range must not become persistent")
		fillObject(large, "replaced")
		entry := readCapacityTransitionRange(t, large, "replaced", len(next))
		require.True(t, entry.done)
		require.True(t, bytes.Equal(next, entry.Data), "replacement returned wrong bytes")
	})
}

func TestDiskCacheCapacityTransitionRetirementFailure(t *testing.T) {
	dir := t.TempDir()
	large, closeLarge := openCapacityTransitionCache(t, dir, transitionLargeCapacity)
	data := []byte("persisted")
	fillCapacityTransitionRange(t, large, "object", data)
	closeLarge()
	require.FileExists(t, large.rangeStatePath)

	// Keep the state readable but forbid retiring it or removing its range.
	rangeDir := large.rangeDir("object")
	for _, path := range []string{dir, filepath.Dir(rangeDir), rangeDir} {
		require.NoError(t, os.Chmod(path, 0555))
		t.Cleanup(func() { assert.NoError(t, os.Chmod(path, 0755)) })
	}
	probe, err := os.CreateTemp(dir, "write-probe")
	if err == nil {
		require.NoError(t, probe.Close())
		require.NoError(t, os.Remove(probe.Name()))
		t.Skip("filesystem permissions do not prevent writes by this process")
	}
	require.ErrorIs(t, err, os.ErrPermission)

	cache, err := NewDiskCache(t.Context(), dir, fscache.ConstCapacity(transitionSmallCapacity), nil, false, nil, "")
	if cache != nil {
		cache.Close(context.Background())
	}
	require.Error(t, err, "reopen must fail if it cannot retire the persisted namespace")
	require.Nil(t, cache)
}
