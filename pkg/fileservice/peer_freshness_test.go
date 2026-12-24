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

package fileservice

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

// peerFreshnessFS uses a disk-backed object store and either a private disk
// cache, with memory disabled, or no caches. Each owner is closed at cleanup.
func peerFreshnessFS(t *testing.T, source, cacheDir string) (*S3FS, func()) {
	t.Helper()
	args := ObjectStorageArguments{Name: "shared", Endpoint: "disk", Bucket: source}
	cfg := DisabledCacheConfig
	if cacheDir != "" {
		cfg = CacheConfig{DiskPath: &cacheDir, DiskCapacity: ptrTo[toml.ByteSize](1 << 20), MemoryCapacity: ptrTo[toml.ByteSize](DisableCacheCapacity)}
	}
	fs, err := NewS3FS(t.Context(), args, cfg, nil, cacheDir == "", false)
	require.NoError(t, err)
	closeFS := sync.OnceFunc(func() { fs.Close(context.Background()) })
	t.Cleanup(closeFS)
	if cacheDir != "" {
		require.Nil(t, fs.memCache)
		require.NotNil(t, fs.diskCache)
		select {
		case <-fs.diskCache.load.done:
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
	return fs, closeFS
}

func peerFreshnessRead(t *testing.T, fs *S3FS, path string, policy Policy) (string, bool, error) {
	t.Helper()
	v := IOVector{FilePath: path, Policy: policy | SkipFullFilePreloads | ExactRead, Entries: []IOEntry{{Offset: 1, Size: 3}}}
	defer v.Release()
	err := fs.Read(t.Context(), &v)
	return string(v.Entries[0].Data), v.Entries[0].WasFromCache(), err
}

func TestPeerMutationUsesCurrentObject(t *testing.T) {
	for _, spelling := range []struct{ name, warm, read string }{
		{"canonical", "key", "key"},
		{"alias_fill", "./key", "key"},
		{"alias_read", "key", "shared:/dir/../key"},
	} {
		for _, state := range []string{"live", "reopen"} {
			for _, mutation := range []string{"delete", "recreate"} {
				t.Run(spelling.name+"/"+state+"/"+mutation, func(t *testing.T) {
					ctx := t.Context()
					source, readerDir, writerDir := t.TempDir(), t.TempDir(), t.TempDir()
					writer, _ := peerFreshnessFS(t, source, writerDir)
					reader, closeReader := peerFreshnessFS(t, source, readerDir)
					oracle, _ := peerFreshnessFS(t, source, "")
					write := func(value string) {
						t.Helper()
						require.NoError(t, writer.Write(ctx, IOVector{FilePath: "key", Entries: []IOEntry{{Data: []byte(value), Size: int64(len(value))}}}))
					}
					write("abcde")
					first, _, err := peerFreshnessRead(t, reader, spelling.warm, 0)
					require.NoError(t, err)
					require.Equal(t, "bcd", first)
					reader.FlushCache(ctx)
					second, warmed, err := peerFreshnessRead(t, reader, spelling.warm, 0)
					require.NoError(t, err)
					require.Equal(t, "bcd", second)
					t.Logf("warm path=%q range=%q second_hit=%t", spelling.warm, second, warmed)
					if spelling.warm == "key" {
						require.True(t, warmed, "canonical warming must populate disk cache")
					}
					reader.FlushCache(ctx)
					if state == "reopen" {
						closeReader()
					}
					require.NoError(t, writer.Delete(ctx, "key"))
					if mutation == "recreate" {
						write("uvwxy")
					}
					if state == "reopen" {
						reader, _ = peerFreshnessFS(t, source, readerDir)
					}
					sourceData, _, sourceErr := peerFreshnessRead(t, oracle, spelling.read, SkipAllCache)
					uncached, uncachedHit, uncachedErr := peerFreshnessRead(t, reader, spelling.read, SkipAllCache)
					got, hit, gotErr := peerFreshnessRead(t, reader, spelling.read, 0)
					t.Logf("oracle path=%q data=%q err=%v; SkipAllCache data=%q hit=%t err=%v; ordinary data=%q hit=%t err=%v", spelling.read, sourceData, sourceErr, uncached, uncachedHit, uncachedErr, got, hit, gotErr)
					require.False(t, uncachedHit)
					if mutation == "delete" {
						require.True(t, moerr.IsMoErrCode(sourceErr, moerr.ErrFileNotFound), "oracle error=%v", sourceErr)
						require.True(t, moerr.IsMoErrCode(uncachedErr, moerr.ErrFileNotFound), "SkipAllCache returned %q, err=%v", uncached, uncachedErr)
						require.True(t, moerr.IsMoErrCode(gotErr, moerr.ErrFileNotFound), "cached reader returned %q (hit=%t), err=%v", got, hit, gotErr)
					} else {
						require.NoError(t, sourceErr)
						require.Equal(t, "vwx", sourceData)
						require.NoError(t, uncachedErr)
						require.Equal(t, sourceData, uncached)
						require.NoError(t, gotErr)
						require.Equal(t, sourceData, got, "hit=%t", hit)
					}
				})
			}
		}
	}
}

func TestPeerReplacementAcrossPrefetchUnits(t *testing.T) {
	const unit = 4096
	reader, storage, original := newPrefetchRangeFS(t, unit, 2*unit)
	writer, _ := peerFreshnessFS(t, reader.rawStorage.(*diskObjectStorage).path, "")

	// Cold read, then a full hit in the first unit. Leave the next unit cold.
	require.Equal(t, original[:8], readRangeOf(t, reader, 0, 0, 8))
	require.EqualValues(t, unit, storage.bytes.Load())
	require.Equal(t, original[8:16], readRangeOf(t, reader, 0, 8, 8))
	require.EqualValues(t, unit, storage.bytes.Load())

	ctx := t.Context()
	replacement := bytes.Repeat([]byte("Z"), len(original))
	require.NoError(t, writer.Delete(ctx, "object"))
	require.NoError(t, writer.Write(ctx, IOVector{
		FilePath: "object", Entries: []IOEntry{{Data: replacement, Size: int64(len(replacement))}},
	}))

	// A normal read takes four bytes from each unit. Only the second
	// should need a fill, but all eight must reflect the replacement.
	got := readRangeOf(t, reader, 0, unit-4, 8)
	require.EqualValues(t, 2*unit, storage.bytes.Load())
	require.Equal(t, replacement[unit-4:unit+4], got)
	require.Equal(t, replacement[:8], readRangeOf(t, reader, 0, 0, 8))
}

func TestPeerPartialHitWithOversizedBuffer(t *testing.T) {
	const unit = 4096
	for _, tc := range []struct {
		name              string
		fileSize, bufSize int
		replace           bool
	}{
		{"unchanged", 2 * unit, 16, false},
		{"past_eof", 2 * unit, 2 * unit, false},
		{"replaced", 2 * unit, 16, true},
		{"replaced_past_eof", 2 * unit, 2 * unit, true},
		{"ends_at_eof", unit + 4, 16, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader, storage, data := newPrefetchRangeFS(t, unit, tc.fileSize)
			require.Equal(t, data[:8], readRangeOf(t, reader, 0, 0, 8))
			require.EqualValues(t, unit, storage.bytes.Load())

			ctx := t.Context()
			if tc.replace {
				writer, _ := peerFreshnessFS(t, reader.rawStorage.(*diskObjectStorage).path, "")
				data = bytes.Repeat([]byte("Z"), len(data))
				require.NoError(t, writer.Delete(ctx, "object"))
				require.NoError(t, writer.Write(ctx, IOVector{
					FilePath: "object", Entries: []IOEntry{{Data: data, Size: int64(len(data))}},
				}))
			}

			// Only the first four bytes of the requested range are cached.
			buf := bytes.Repeat([]byte{0xa5}, tc.bufSize)
			v := IOVector{
				FilePath: "object", Policy: SkipFullFilePreloads | SkipMemoryCache,
				Entries: []IOEntry{{Offset: unit - 4, Size: 8, Data: buf}},
			}
			defer v.Release()
			require.NoError(t, reader.Read(ctx, &v))
			require.True(t, v.Entries[0].reusedRange)
			require.Equal(t, data[unit-4:unit+4], buf[:8])
			require.Equal(t, bytes.Repeat([]byte{0xa5}, tc.bufSize-8), buf[8:])
		})
	}
}
