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
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/require"
)

func TestFileServiceDeleteDuringMemoryFill(t *testing.T) {
	for _, backend := range []string{"local", "s3"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			config := CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)}
			var fs FileService
			var err error
			if backend == "s3" {
				fs, err = NewS3FS(ctx, ObjectStorageArguments{Name: "qa", Endpoint: "disk", Bucket: t.TempDir()}, config, nil, false, false)
			} else {
				fs, err = NewLocalFS(ctx, "qa", t.TempDir(), config, nil)
			}
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })

			{
				const path = "ordinary"
				const policy = Policy(0)
				t.Run(path, func(t *testing.T) {
					write := func(value string) {
						t.Helper()
						require.NoError(t, fs.Write(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Size: int64(len(value)), Data: []byte(value)}}}))
					}
					read := func() *IOVector {
						v := &IOVector{FilePath: path, Policy: policy, Entries: []IOEntry{{
							Size: 3, CachedDataSize: 3, ToCacheData: CacheOriginalData,
							DecodeSharing: DecodeSharing{Codec: "test/raw"},
						}}}
						t.Cleanup(v.Release)
						return v
					}
					write("old")
					old := read()
					old.Entries[0].ToCacheData.Decode = func(ctx context.Context, r io.Reader, b []byte, alloc CacheDataAllocator) (fscache.Data, error) {
						if err := fs.Delete(ctx, "qa:/"+path); err != nil {
							return nil, err
						}
						return CacheOriginalData.Decode(ctx, r, b, alloc)
					}
					require.NoError(t, fs.Read(ctx, old))
					require.Equal(t, "old", string(old.Entries[0].CachedData.Bytes()))
					require.True(t, moerr.IsMoErrCode(fs.Read(ctx, read()), moerr.ErrFileNotFound))
					if s3, ok := fs.(*S3FS); ok {
						// The delete completes on a goroutine of its own once the read it
						// ran in leaves; until then, a read of the object caches nothing.
						require.Eventually(t, func() bool { return !s3.ghosts.exist(path) },
							10*time.Second, time.Millisecond)
					}
					write("new")
					current := read()
					require.NoError(t, fs.Read(ctx, current))
					require.Equal(t, "new", string(current.Entries[0].CachedData.Bytes()))
					hit := read()
					require.NoError(t, fs.ReadCache(ctx, hit))
					require.NotNil(t, hit.Entries[0].CachedData)
					require.Equal(t, "new", string(hit.Entries[0].CachedData.Bytes()))
				})
			}
		})
	}
}

func TestS3FSDeletedRangeCannotBeRepublished(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprint("async=", async), func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			fs, err := NewS3FS(ctx, ObjectStorageArguments{Name: "data", Endpoint: "disk", Bucket: t.TempDir()},
				CacheConfig{DiskPath: &dir, DiskCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil, false, false)
			require.NoError(t, err)
			defer fs.Close(ctx)
			_ = async // publication scheduling is owned by cache v2
			write := func(data string) error {
				return fs.Write(ctx, IOVector{FilePath: "dir/obj", Policy: SkipDiskCacheWrites,
					Entries: []IOEntry{{Size: int64(len(data)), Data: []byte(data)}}})
			}
			require.NoError(t, write("xoldz"))
			old := IOVector{FilePath: "dir/obj", Policy: SkipFullFilePreloads | SkipMemoryCache, Entries: []IOEntry{{
				Offset: 1, Size: 3,
				ToCacheData: CacheDataConstructor{Format: rawCacheFormat, Decode: func(ctx context.Context, r io.Reader, b []byte, a CacheDataAllocator) (fscache.Data, error) {
					if err := fs.Delete(ctx, "data:/dir//obj"); err != nil {
						return nil, err
					}
					if err := write("xnewz"); err != nil {
						return nil, err
					}
					return CacheOriginalData.Decode(ctx, r, b, a)
				}},
			}}}
			defer old.Release()
			require.NoError(t, fs.Read(ctx, &old))
			require.Equal(t, "old", string(old.Entries[0].CachedData.Bytes()))
			fs.diskCache.Flush(ctx)
			next := IOVector{FilePath: "dir/obj", Policy: SkipFullFilePreloads | SkipMemoryCache,
				Entries: []IOEntry{{Offset: 1, Size: 3}}}
			defer next.Release()
			require.NoError(t, fs.Read(ctx, &next))
			require.Equal(t, "new", string(next.Entries[0].Data))
		})
	}
}

func TestLocalFSWritesRetireCachedReads(t *testing.T) {
	for _, operation := range []string{"replace", "mutate", "partial-mutate"} {
		t.Run(operation, func(t *testing.T) {
			ctx := t.Context()
			diskPath := t.TempDir()
			fs, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{
				MemoryCapacity: ptrTo[toml.ByteSize](1 << 20),
				DiskCapacity:   ptrTo[toml.ByteSize](1 << 20), DiskPath: &diskPath,
				enableDiskCacheForLocalFS: true,
			}, nil)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })

			path := "dir/object"
			require.NoError(t, fs.Write(ctx, IOVector{
				FilePath: path, Entries: []IOEntry{{Size: 3, Data: []byte("old")}},
			}))
			// Register before the vectors so cleanup checks ownership after
			// every read result has been released, without relying on GC.
			allocator := &limitedReadAllocator{successes: math.MaxInt}
			ctx = context.WithValue(ctx, ioEntryAllocatorKey{}, allocator)
			t.Cleanup(func() {
				require.Positive(t, allocator.calls)
				require.Equal(t, allocator.calls, allocator.releases, "raw read buffers")
			})
			read := func(policy Policy) *IOVector {
				t.Helper()
				v := &IOVector{FilePath: path, Policy: policy, Entries: []IOEntry{{
					Size: 3, ToCacheData: CacheOriginalData,
				}}}
				t.Cleanup(v.Release)
				return v
			}
			require.NoError(t, fs.Read(ctx, read(0)))
			if operation == "replace" {
				// Failure while staging must leave the previously cached file intact.
				require.Error(t, fs.Replace(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Size: 4, Data: []byte("bad")}}}))
			}
			hit := read(0)
			require.NoError(t, fs.ReadCache(ctx, hit))
			require.NotNil(t, hit.Entries[0].CachedData)
			require.Equal(t, "old", string(hit.Entries[0].CachedData.Bytes()))

			// Pause the old storage read in its converter, after reading the old
			// bytes and before publishing anything to either cache.
			inFlight := read(SkipMemoryCacheReads | SkipDiskCacheReads)
			inFlight.Entries[0].ToCacheData.Decode = func(ctx context.Context, r io.Reader, b []byte, a CacheDataAllocator) (fscache.Data, error) {
				old, err := CacheOriginalData.Decode(ctx, r, b, a)
				if err != nil {
					return nil, err
				}
				entry := IOEntry{Size: 3, Data: []byte("new")}
				if operation == "replace" {
					err = fs.Replace(ctx, IOVector{FilePath: "local:/dir/./object", Entries: []IOEntry{entry}})
				} else {
					var mutator Mutator
					mutator, err = fs.NewMutator(ctx, "local:/dir/./object")
					if err == nil {
						if operation == "partial-mutate" {
							writeErr := errors.New("reader stopped after writing")
							entry.ReaderForWrite = io.MultiReader(strings.NewReader("new"), iotest.ErrReader(writeErr))
							mutateErr := mutator.Mutate(ctx, entry)
							if !errors.Is(mutateErr, writeErr) {
								err = fmt.Errorf("partial write should return %v, got %v", writeErr, mutateErr)
							}
						} else {
							err = mutator.Mutate(ctx, entry)
						}
						err = errors.Join(err, mutator.Close())
					}
				}
				if err != nil {
					old.Release()
					return nil, err
				}
				return old, nil
			}
			require.NoError(t, fs.Read(ctx, inFlight))
			require.Equal(t, "old", string(inFlight.Entries[0].CachedData.Bytes()))

			direct := read(SkipAllCache)
			require.NoError(t, fs.Read(ctx, direct))
			require.Equal(t, "new", string(direct.Entries[0].CachedData.Bytes()))
			for _, policy := range []Policy{0, SkipMemoryCache} {
				current := read(policy)
				require.NoError(t, fs.Read(ctx, current))
				require.Equal(t, direct.Entries[0].CachedData.Bytes(), current.Entries[0].CachedData.Bytes())
			}
		})
	}
}

func TestLocalFSDeleteRejectsInvalidListBeforeMutation(t *testing.T) {
	ctx := t.Context()
	fs, err := NewLocalFS(ctx, "local", t.TempDir(), CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)}, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)
	for _, path := range []string{"dir/first", "last"} {
		require.NoError(t, fs.Write(ctx, IOVector{FilePath: path, Entries: []IOEntry{{Size: 1, Data: []byte("a")}}}))
		v := IOVector{FilePath: path, Entries: []IOEntry{{Size: 1, ToCacheData: CacheOriginalData}}}
		require.NoError(t, fs.Read(ctx, &v))
		v.Release()
	}
	err = fs.Delete(ctx, "local:/dir/./first", "wrong:/bad", "last")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrWrongService))
	for _, path := range []string{"dir/first", "last"} {
		v := IOVector{FilePath: path, Entries: []IOEntry{{Size: 1}}}
		require.NoError(t, fs.ReadCache(ctx, &v))
		require.NotNil(t, v.Entries[0].CachedData, "all paths must be validated before storage changes")
		v.Release()
	}
}
