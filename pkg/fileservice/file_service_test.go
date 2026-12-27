// Copyright 2022 Matrix Origin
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
	"crypto/rand"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	mrand "math/rand"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newReadContractFS(t *testing.T, backend, root string, disk bool) FileService {
	t.Helper()
	cfg := Config{
		Name: "shared", Backend: backend, DataDir: root,
		S3:    ObjectStorageArguments{Endpoint: "disk", Bucket: root},
		Cache: CacheConfig{MemoryCapacity: ptrTo[toml.ByteSize](1 << 20)},
	}
	if disk {
		cfg.Cache.DiskCapacity = ptrTo[toml.ByteSize](1 << 20)
		cfg.Cache.DiskPath = ptrTo(t.TempDir())
		cfg.Cache.enableDiskCacheForLocalFS = true
	}
	fs, err := NewFileService(t.Context(), cfg, nil)
	require.NoError(t, err)
	if cached, ok := fs.(CachingFileService); ok {
		cached.SetAsyncUpdate(false)
	}
	t.Cleanup(func() { fs.Close(context.Background()) })
	return fs
}

func TestFileServiceLateReadObservesDeletionByAnotherInstance(t *testing.T) {
	for _, tc := range []struct {
		backend string
		disk    bool
	}{{"DISK", false}, {"DISK-V2", true}, {"S3", false}, {"S3", true}} {
		t.Run(fmt.Sprintf("%s/disk-cache=%t", tc.backend, tc.disk), func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			writer, reader := newReadContractFS(t, tc.backend, root, tc.disk), newReadContractFS(t, tc.backend, root, tc.disk)
			write := func(value string) {
				t.Helper()
				require.NoError(t, writer.Write(ctx, IOVector{FilePath: "object", Entries: []IOEntry{{
					Size: 3, Data: []byte(value),
				}}}))
			}
			read := func(policy Policy) *IOVector {
				v := &IOVector{FilePath: "object", Policy: policy | SkipFullFilePreloads, Entries: []IOEntry{{
					Size: 3, ToCacheData: CacheOriginalData,
				}}}
				t.Cleanup(v.Release)
				return v
			}
			write("old")
			late := read(MemoryCacheNoEvict)
			require.NoError(t, reader.Read(ctx, late))
			require.Equal(t, "old", string(late.Entries[0].CachedData.Bytes()))
			require.Equal(t, Policy(MemoryCacheNoEvict|SkipFullFilePreloads), late.Policy)
			probe := read(0)
			require.NoError(t, reader.ReadCache(ctx, probe))
			require.Nil(t, probe.Entries[0].CachedData)
			// Prime an ordinary entry too. An unprotected late read must
			// observe storage even if a different reader populated the cache.
			require.NoError(t, reader.Read(ctx, read(0)))
			hit := read(0)
			require.NoError(t, reader.Read(ctx, hit))
			require.True(t, hit.Entries[0].WasFromCache())
			require.NoError(t, writer.Delete(ctx, "object"))
			for _, policy := range []Policy{SkipAllCache, MemoryCacheNoEvict} {
				err := reader.Read(ctx, read(policy))
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "%v", err)
			}
			write("new")
			extra := new(publicationVectorCache)
			current := read(MemoryCacheNoEvict)
			current.Caches = []IOVectorCache{extra}
			require.NoError(t, reader.Read(ctx, current))
			require.Equal(t, "new", string(current.Entries[0].CachedData.Bytes()))
			require.False(t, current.Entries[0].WasFromCache())
			require.Zero(t, extra.reads.Load())
			require.Zero(t, extra.updates.Load())
		})
	}
}

func exactReadTestDecoder(size int) CacheDataConstructor {
	return CacheDataConstructor{Decode: func(ctx context.Context, r io.Reader, _ []byte, a CacheDataAllocator) (fscache.Data, error) {
		b := make([]byte, size)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, err
		}
		return a.CopyToCacheData(ctx, b), nil
	}}
}

type writerFunc func([]byte) (int, error)

func (w writerFunc) Write(p []byte) (int, error) { return w(p) }

func TestFailedReadPreservesReplacementReader(t *testing.T) {
	for _, backend := range []string{"MEM", "DISK", "DISK-ETL", "S3"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			fs := newReadContractFS(t, backend, t.TempDir(), false)
			require.NoError(t, fs.Write(ctx, IOVector{
				FilePath: "obj", Policy: SkipAllCache,
				Entries: []IOEntry{{Size: 6, Data: []byte("abcdef")}},
			}))

			var out io.ReadCloser
			failed := IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{
				{Size: 2, ReadCloserForRead: &out},
				{Offset: 5, Size: 1, WriterForRead: writerFunc(func([]byte) (int, error) {
					return 0, io.ErrClosedPipe
				})},
			}}
			require.ErrorIs(t, fs.Read(ctx, &failed), io.ErrClosedPipe)
			if out != nil {
				require.NoError(t, out.Close())
				out = nil
			}

			// A second read can reuse the output variable before deferred
			// cleanup of the failed vector runs.
			next := IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{
				{Offset: 2, Size: 3, ReadCloserForRead: &out},
			}}
			require.NoError(t, fs.Read(ctx, &next))
			defer next.Release()
			require.NotNil(t, out)
			defer out.Close()
			failed.ReleaseReadResultOnError()
			require.NotNil(t, out)
			data, err := io.ReadAll(out)
			require.NoError(t, err)
			require.Equal(t, "cde", string(data))
		})
	}
}

// A named decoder returns different bytes from the raw extent. Prime it first,
// then check each caller destination whether the bytes come from disk or storage.
func TestFileServiceReadDestinations(t *testing.T) {
	decode := CacheDataConstructor{Format: "test/uppercase", Decode: func(ctx context.Context, r io.Reader, _ []byte, a CacheDataAllocator) (fscache.Data, error) {
		b, err := io.ReadAll(r)
		if err != nil {
			return nil, err
		}
		return a.CopyToCacheData(ctx, bytes.ToUpper(b)), nil
	}}
	const raw = "payload"
	for _, backend := range []string{"DISK", "S3", "DISK-ETL", "MEM"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			fs := newReadContractFS(t, backend, root, backend == "DISK" || backend == "S3")
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: "obj", Entries: []IOEntry{{Size: int64(len(raw)), Data: []byte(raw)}}}))
			read := func(policy Policy, entry IOEntry) (*IOVector, error) {
				entry.Size, entry.ToCacheData = int64(len(raw)), decode
				v := &IOVector{FilePath: "obj", Policy: policy | SkipFullFilePreloads, Entries: []IOEntry{entry}}
				err := fs.Read(ctx, v)
				if err != nil {
					v.ReleaseReadResultOnError()
				} else {
					t.Cleanup(v.Release)
				}
				return v, err
			}
			// A cold mixed read must not publish the buffer tail to the next caller.
			_, err := read(SkipDiskCache, IOEntry{Data: []byte("???????????")})
			require.NoError(t, err)
			value, err := read(SkipDiskCache, IOEntry{})
			require.NoError(t, err)
			require.Equal(t, "PAYLOAD", string(value.Entries[0].CachedData.Bytes()))
			for _, policy := range []Policy{0, SkipDiskCache} {
				t.Run(fmt.Sprintf("policy-%d", policy), func(t *testing.T) {
					buf := []byte("???????????")
					v, err := read(policy, IOEntry{Data: buf})
					require.NoError(t, err)
					require.Equal(t, raw+"????", string(buf))
					require.Equal(t, raw, string(v.Entries[0].Data))
					require.Equal(t, "PAYLOAD", string(v.Entries[0].CachedData.Bytes()))

					v, err = read(policy, IOEntry{Data: make([]byte, 0, 1)})
					require.NoError(t, err)
					require.Equal(t, raw, string(v.Entries[0].Data))

					var dst bytes.Buffer
					v, err = read(policy, IOEntry{WriterForRead: &dst})
					require.NoError(t, err)
					require.Equal(t, raw, dst.String())
					require.NotNil(t, v.Entries[0].CachedData)
					require.Equal(t, "PAYLOAD", string(v.Entries[0].CachedData.Bytes()))

					var rc io.ReadCloser
					v, err = read(policy, IOEntry{ReadCloserForRead: &rc})
					require.NoError(t, err)
					require.NotNil(t, rc)
					b, err := io.ReadAll(rc)
					require.NoError(t, err)
					require.NoError(t, rc.Close())
					require.Equal(t, raw, string(b))
					require.NotNil(t, v.Entries[0].CachedData)
					require.Equal(t, "PAYLOAD", string(v.Entries[0].CachedData.Bytes()))
				})
			}
			t.Run("read to end into a reused buffer", func(t *testing.T) {
				buf := []byte("????????")
				v := &IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{{Offset: 2, Size: -1, Data: buf, ToCacheData: decode}}}
				defer v.Release()
				require.NoError(t, fs.Read(ctx, v))
				require.Equal(t, "yload???", string(buf))
				require.Equal(t, "yload", string(v.Entries[0].Data))
				require.Equal(t, "YLOAD", string(v.Entries[0].CachedData.Bytes()))
			})
			t.Run("writer failure", func(t *testing.T) {
				for _, policy := range []Policy{0, SkipDiskCache} {
					for _, accepted := range []int{3, len(raw)} {
						w := &failingWriter{limit: accepted, err: context.DeadlineExceeded}
						v := &IOVector{FilePath: "obj", Policy: policy | SkipFullFilePreloads, Entries: []IOEntry{{Size: int64(len(raw)), WriterForRead: w, ToCacheData: exactReadTestDecoder(len(raw))}}}
						err := fs.Read(ctx, v)
						t.Cleanup(v.ReleaseReadResultOnError)
						require.Equal(t, w.err, err)
						require.Equal(t, raw[:accepted], w.received.String())
						require.Nil(t, v.Entries[0].CachedData)
					}
				}
			})
			t.Run("short fixed reader", func(t *testing.T) {
				var rc io.ReadCloser
				v := &IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{
					{Size: 1}, {Offset: 5, Size: 5, ReadCloserForRead: &rc},
				}}
				err := fs.Read(ctx, v)
				if err != nil {
					v.ReleaseReadResultOnError()
				} else {
					defer v.Release()
					require.NotNil(t, rc)
					defer rc.Close()
					var b []byte
					b, err = io.ReadAll(rc)
					require.Equal(t, "ad", string(b))
				}
				require.True(t, moerr.IsMoErrCode(moerr.ConvertGoError(ctx, err), moerr.ErrUnexpectedEOF), "%v", err)
			})
			t.Run("multiple entries and destinations", func(t *testing.T) {
				var dst bytes.Buffer
				var rc io.ReadCloser
				var output io.Writer = &dst
				if backend != "MEM" {
					peer := newReadContractFS(t, backend, root, false)
					output = writerFunc(func(p []byte) (int, error) {
						require.NoError(t, peer.Delete(ctx, "obj"))
						require.NoError(t, peer.Write(ctx, IOVector{FilePath: "obj", Policy: SkipAllCache,
							Entries: []IOEntry{{Data: []byte("changed"), Size: 7}}}))
						return dst.Write(p)
					})
				}
				v := &IOVector{FilePath: "obj", Policy: SkipAllCache, Entries: []IOEntry{
					{Size: 1},
					{Offset: 1, Size: 2, WriterForRead: output, ReadCloserForRead: &rc, ToCacheData: decode},
				}}
				require.NoError(t, fs.Read(ctx, v))
				defer v.Release()
				require.Equal(t, "p", string(v.Entries[0].Data))
				require.Equal(t, "ay", dst.String())
				require.NotNil(t, rc)
				b, err := io.ReadAll(rc)
				require.NoError(t, err)
				require.NoError(t, rc.Close())
				require.Equal(t, "ay", string(b))
				require.NotNil(t, v.Entries[1].CachedData)
				require.Equal(t, "AY", string(v.Entries[1].CachedData.Bytes()))
			})
		})
	}
}

func TestDiskCachePublishesOnlyMaterializedRanges(t *testing.T) {
	fs := newReadContractFS(t, "S3", t.TempDir(), true)
	const policy = SkipFullFilePreloads | SkipMemoryCache
	for _, tc := range []struct {
		name   string
		size   int64
		reader bool
	}{
		{"writer", 6, false}, {"writer-to-EOF", -1, false},
		{"reader", 6, true}, {"reader-to-EOF", -1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			require.NoError(t, fs.Write(ctx, IOVector{FilePath: tc.name, Policy: SkipAllCache, Entries: []IOEntry{{Size: 7, Data: []byte("abcdefg")}}}))
			var dst bytes.Buffer
			var rc io.ReadCloser
			v := IOVector{FilePath: tc.name, Policy: policy, Entries: []IOEntry{
				{Size: -1}, {Offset: 1, Size: tc.size, Data: []byte("??????")},
			}}
			if tc.reader {
				v.Entries[1].ReadCloserForRead = &rc
			} else {
				v.Entries[1].WriterForRead = &dst
			}
			defer v.Release()
			require.NoError(t, fs.Read(ctx, &v))
			if tc.reader {
				require.NotNil(t, rc)
				_, err := io.Copy(&dst, rc)
				require.NoError(t, err)
				require.NoError(t, rc.Close())
			}
			require.Equal(t, "bcdefg", dst.String())
			next := IOVector{FilePath: tc.name, Policy: policy, Entries: []IOEntry{{Offset: 1, Size: 6}, {Size: 7}}}
			defer next.Release()
			require.NoError(t, fs.Read(ctx, &next))
			require.Equal(t, "bcdefg", string(next.Entries[0].Data))
			require.True(t, next.Entries[1].WasFromCache(), "materialized range stays reusable")
		})
	}
}

func testFileService(
	t *testing.T,
	policy Policy,
	newFS func(name string) FileService,
) {
	testFileServiceWithContext(t, policy, func(_ context.Context, name string) FileService {
		return newFS(name)
	})
}

func testFileServiceWithContext(
	t *testing.T,
	policy Policy,
	newFS func(context.Context, string) FileService,
) {
	fsName := time.Now().Format("fs-2006-01-02-15-04-05")
	// Real object-storage specs are part of this shared test suite. Bound the
	// constructor and the whole suite so a remote outage cannot consume the
	// package-level Go test timeout.
	testCtx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()

	t.Run("basic", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		assert.True(t, strings.Contains(fs.Name(), fsName))

		entries, err := SortedList(fs.List(ctx, ""))
		assert.Nil(t, err)
		assert.Equal(t, 0, len(entries))

		err = fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset: 0,
					Size:   4,
					Data:   []byte("1234"),
				},
				{
					Offset: 4,
					Size:   4,
					Data:   []byte("5678"),
				},
				{
					Offset:         8,
					Size:           3,
					ReaderForWrite: bytes.NewReader([]byte("9ab")),
				},
			},
			Policy: policy,
		})
		assert.Nil(t, err)

		entries, err = SortedList(fs.List(ctx, ""))
		assert.Nil(t, err)
		assert.Equal(t, 1, len(entries))

		buf1 := new(bytes.Buffer)
		var r io.ReadCloser
		buf2 := make([]byte, 4)
		vec := IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				0: {
					Offset: 2,
					Size:   2,
				},
				1: {
					Offset: 2,
					Size:   4,
					Data:   buf2,
				},
				2: {
					Offset: 7,
					Size:   1,
				},
				3: {
					Offset: 0,
					Size:   1,
				},
				4: {
					Offset:            0,
					Size:              7,
					ReadCloserForRead: &r,
				},
				5: {
					Offset:        4,
					Size:          2,
					WriterForRead: buf1,
				},
				6: {
					Offset: 0,
					Size:   -1,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, &vec)
		assert.Nil(t, err)
		assert.Equal(t, []byte("34"), vec.Entries[0].Data)
		assert.Equal(t, []byte("3456"), vec.Entries[1].Data)
		assert.Equal(t, []byte("3456"), buf2)
		assert.Equal(t, []byte("8"), vec.Entries[2].Data)
		assert.Equal(t, []byte("1"), vec.Entries[3].Data)
		content, err := io.ReadAll(r)
		assert.Nil(t, err)
		assert.Nil(t, r.Close())
		assert.Equal(t, []byte("1234567"), content)
		assert.Equal(t, []byte("56"), buf1.Bytes())
		assert.Equal(t, []byte("123456789ab"), vec.Entries[6].Data)
		vec.Release()

		// stat
		entry, err := fs.StatFile(ctx, "foo")
		assert.Nil(t, err)
		assert.Equal(t, "foo", entry.Name)
		assert.Equal(t, false, entry.IsDir)
		assert.Equal(t, int64(11), entry.Size)

		// read from non-zero offset
		vec = IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset: 7,
					Size:   1,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, &vec)
		assert.Nil(t, err)
		assert.Equal(t, []byte("8"), vec.Entries[0].Data)
		vec.Release()

		// sub path
		err = fs.Write(ctx, IOVector{
			FilePath: "sub/sub2/sub3",
			Entries: []IOEntry{
				{
					Offset: 0,
					Size:   1,
					Data:   []byte("1"),
				},
			},
			Policy: policy,
		})
		assert.Nil(t, err)

	})

	t.Run("WriterForRead", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		err := fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset: 0,
					Size:   4,
					Data:   []byte("1234"),
				},
			},
			Policy: policy,
		})
		assert.Nil(t, err)

		buf := new(bytes.Buffer)
		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset:        0,
					Size:          4,
					WriterForRead: buf,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, vec)
		assert.Nil(t, err)
		assert.Equal(t, []byte("1234"), buf.Bytes())

		buf = new(bytes.Buffer)
		vec = &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset:        0,
					Size:          -1,
					WriterForRead: buf,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, vec)
		assert.Nil(t, err)
		assert.Equal(t, []byte("1234"), buf.Bytes())

	})

	t.Run("ReadCloserForRead", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		err := fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset: 0,
					Size:   4,
					Data:   []byte("1234"),
				},
			},
			Policy: policy,
		})
		assert.Nil(t, err)

		var r io.ReadCloser

		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset:            0,
					Size:              4,
					ReadCloserForRead: &r,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, vec)
		assert.Nil(t, err)
		data, err := io.ReadAll(r)
		assert.Nil(t, err)
		assert.Equal(t, []byte("1234"), data)
		err = r.Close()
		assert.Nil(t, err)

		vec = &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset:            0,
					Size:              3,
					ReadCloserForRead: &r,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, vec)
		assert.Nil(t, err)
		data, err = io.ReadAll(r)
		assert.Nil(t, err)
		assert.Equal(t, []byte("123"), data)
		err = r.Close()
		assert.Nil(t, err)

		vec = &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset:            1,
					Size:              3,
					ReadCloserForRead: &r,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, vec)
		assert.Nil(t, err)
		data, err = io.ReadAll(r)
		assert.Nil(t, err)
		assert.Equal(t, []byte("234"), data)
		err = r.Close()
		assert.Nil(t, err)

	})

	t.Run("random", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		for i := 0; i < 8; i++ {
			filePath := fmt.Sprintf("%d", mrand.Int63())

			// random content
			content := make([]byte, _BlockContentSize*4)
			_, err := rand.Read(content)
			assert.Nil(t, err)
			parts := randomCut(content, 16)

			// write
			writeVector := IOVector{
				FilePath: filePath,
				Policy:   policy,
			}
			offset := int64(0)
			for _, part := range parts {
				writeVector.Entries = append(writeVector.Entries, IOEntry{
					Offset: offset,
					Size:   int64(len(part)),
					Data:   part,
				})
				offset += int64(len(part))
			}
			err = fs.Write(ctx, writeVector)
			assert.Nil(t, err)

			// read, align to write vector
			readVector := &IOVector{
				FilePath: filePath,
				Policy:   policy,
			}
			for _, entry := range writeVector.Entries {
				readVector.Entries = append(readVector.Entries, IOEntry{
					Offset: entry.Offset,
					Size:   entry.Size,
				})
			}
			err = fs.Read(ctx, readVector)
			assert.Nil(t, err)
			for i, entry := range readVector.Entries {
				assert.Equal(t, parts[i], entry.Data, "part %d, got %+v", i, entry)
			}
			readVector.Release()

			// read, random entry
			parts = randomCut(content, 16)
			readVector.Entries = readVector.Entries[:0]
			offset = int64(0)
			for _, part := range parts {
				readVector.Entries = append(readVector.Entries, IOEntry{
					Offset: offset,
					Size:   int64(len(part)),
				})
				offset += int64(len(part))
			}
			err = fs.Read(ctx, readVector)
			assert.Nil(t, err)
			for i, entry := range readVector.Entries {
				assert.Equal(t, parts[i], entry.Data, "path: %s, entry: %+v", filePath, entry)
			}
			readVector.Release()

			// read, random entry with ReadCloserForRead
			parts = randomCut(content, 16)
			readVector.Entries = readVector.Entries[:0]
			offset = int64(0)
			readers := make([]io.ReadCloser, len(parts))
			for i, part := range parts {
				readVector.Entries = append(readVector.Entries, IOEntry{
					Offset:            offset,
					Size:              int64(len(part)),
					ReadCloserForRead: &readers[i],
				})
				offset += int64(len(part))
			}
			err = fs.Read(ctx, readVector)
			assert.Nil(t, err)
			wg := new(sync.WaitGroup)
			errCh := make(chan error, 1)
			numDone := int64(0)
			for i, entry := range readVector.Entries {
				wg.Add(1)
				go func() {
					defer wg.Done()
					reader := readers[i]
					data, err := io.ReadAll(reader)
					assert.Nil(t, err)
					reader.Close()
					if !bytes.Equal(parts[i], data) {
						select {
						case errCh <- moerr.NewInternalErrorf(context.Background(),
							"not equal: path: %s, entry: %+v, content %v",
							filePath, entry, content,
						):
						default:
						}
					}
					atomic.AddInt64(&numDone, 1)
				}()
			}
			wg.Wait()
			if int(numDone) != len(parts) {
				t.Fatal()
			}
			select {
			case err := <-errCh:
				t.Fatal(err)
			default:
			}

			// list
			entries, err := SortedList(fs.List(ctx, "/"))
			assert.Nil(t, err)
			for _, entry := range entries {
				if entry.Name != filePath {
					continue
				}
				assert.Equal(t, filePath, entry.Name)
				assert.Equal(t, false, entry.IsDir)
				assert.Equal(t, int64(len(content)), entry.Size)
			}

		}
	})

	t.Run("tree", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		for _, dir := range []string{
			"",
			"foo",
			"bar",
			"qux/quux",
		} {
			for i := int64(0); i < 2; i++ {
				err := fs.Write(ctx, IOVector{
					FilePath: path.Join(dir, fmt.Sprintf("%d", i)),
					Entries: []IOEntry{
						{
							Size: i,
							Data: []byte(strings.Repeat(fmt.Sprintf("%d", i), int(i))),
						},
					},
					Policy: policy,
				})
				assert.Nil(t, err)
			}
		}

		entries, err := SortedList(fs.List(ctx, ""))
		assert.Nil(t, err)
		assert.Equal(t, len(entries), 5)
		sort.Slice(entries, func(i, j int) bool {
			a := entries[i]
			b := entries[j]
			if a.IsDir && !b.IsDir {
				return true
			} else if !a.IsDir && b.IsDir {
				return false
			}
			return a.Name < b.Name
		})
		assert.Equal(t, entries[0].IsDir, true)
		assert.Equal(t, entries[0].Name, "bar")
		assert.Equal(t, entries[1].IsDir, true)
		assert.Equal(t, entries[1].Name, "foo")
		assert.Equal(t, entries[2].IsDir, true)
		assert.Equal(t, entries[2].Name, "qux")
		assert.Equal(t, entries[3].IsDir, false)
		assert.Equal(t, entries[3].Name, "0")
		assert.Equal(t, entries[3].Size, int64(0))
		assert.Equal(t, entries[4].IsDir, false)
		assert.Equal(t, entries[4].Name, "1")
		if _, ok := fs.(ETLFileService); ok {
			assert.Equal(t, entries[4].Size, int64(1))
		}

		entries, err = SortedList(fs.List(ctx, "abc"))
		assert.Nil(t, err)
		assert.Equal(t, len(entries), 0)

		entries, err = SortedList(fs.List(ctx, "foo"))
		assert.Nil(t, err)
		assert.Equal(t, len(entries), 2)
		assert.Equal(t, entries[0].IsDir, false)
		assert.Equal(t, entries[0].Name, "0")
		assert.Equal(t, entries[1].IsDir, false)
		assert.Equal(t, entries[1].Name, "1")

		entries, err = SortedList(fs.List(ctx, "qux/quux"))
		assert.Nil(t, err)
		assert.Equal(t, len(entries), 2)
		assert.Equal(t, entries[0].IsDir, false)
		assert.Equal(t, entries[0].Name, "0")
		assert.Equal(t, entries[1].IsDir, false)
		assert.Equal(t, entries[1].Name, "1")

		// with / suffix
		entries, err = SortedList(fs.List(ctx, "qux/quux/"))
		assert.Nil(t, err)
		assert.Equal(t, len(entries), 2)
		assert.Equal(t, entries[0].IsDir, false)
		assert.Equal(t, entries[0].Name, "0")
		assert.Equal(t, entries[1].IsDir, false)
		assert.Equal(t, entries[1].Name, "1")

		// with / prefix
		entries, err = SortedList(fs.List(ctx, "/qux/quux/"))
		assert.Nil(t, err)
		assert.Equal(t, len(entries), 2)
		assert.Equal(t, entries[0].IsDir, false)
		assert.Equal(t, entries[0].Name, "0")
		assert.Equal(t, entries[1].IsDir, false)
		assert.Equal(t, entries[1].Name, "1")

		// with fs name
		entries, err = SortedList(fs.List(ctx, JoinPath(fs.Name(), "qux/quux/")))
		assert.Nil(t, err)
		assert.Equal(t, len(entries), 2)
		assert.Equal(t, entries[0].IsDir, false)
		assert.Equal(t, entries[0].Name, "0")
		assert.Equal(t, entries[1].IsDir, false)
		assert.Equal(t, entries[1].Name, "1")

		// with fs name and / prefix and suffix
		entries, err = SortedList(fs.List(ctx, JoinPath(fs.Name(), "/qux/quux/")))
		assert.Nil(t, err)
		assert.Equal(t, len(entries), 2)
		assert.Equal(t, entries[0].IsDir, false)
		assert.Equal(t, entries[0].Name, "0")
		assert.Equal(t, entries[1].IsDir, false)
		assert.Equal(t, entries[1].Name, "1")

		// early break
		for _, err := range fs.List(ctx, JoinPath(fs.Name(), "/qux/quux/")) {
			if err != nil {
				t.Fatal(err)
			}
			break
		}

		for _, entry := range entries {
			err := fs.Delete(ctx, path.Join("qux/quux", entry.Name))
			assert.Nil(t, err)
			// delete again
			err = fs.Delete(ctx, path.Join("qux/quux", entry.Name))
			assert.Nil(t, err)
		}
		entries, err = SortedList(fs.List(ctx, "qux/quux"))
		assert.Nil(t, err)
		assert.Equal(t, 0, len(entries))

	})

	t.Run("errors", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		err := fs.Read(ctx, &IOVector{
			FilePath: "foo",
			Policy:   policy,
		})
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrEmptyVector))

		err = fs.Read(ctx, &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: -1,
				},
			},
			Policy: policy,
		})
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound))

		err = fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: 2,
					Data: []byte("ab"),
				},
			},
			Policy: policy,
		})
		assert.Nil(t, err)
		err = fs.Write(ctx, IOVector{
			FilePath: "foo",
			Policy:   policy,
		})
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists))

		err = fs.Read(ctx, &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset: 0,
					Size:   3,
				},
			},
			Policy: policy,
		})
		assert.True(t, moerr.IsMoErrCode(moerr.ConvertGoError(ctx, err), moerr.ErrUnexpectedEOF))

		err = fs.Read(ctx, &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Offset: 1,
					Size:   0,
				},
			},
			Policy: policy,
		})
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrEmptyRange))

		err = fs.Write(ctx, IOVector{
			FilePath: "bar",
			Entries: []IOEntry{
				{
					Size: 1,
				},
			},
			Policy: policy,
		})
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrSizeNotMatch))

		err = fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					ReaderForWrite: iotest.ErrReader(io.ErrNoProgress),
				},
			},
			Policy: policy,
		})
		// fs leaking io error, but I don't know what this test really tests.
		// assert.True(t, err == io.ErrNoProgress)
		// assert.True(t, moerr.IsMoErrCode(moerr.ConvertGoError(err), moerr.ErrInternal))
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists))

		vector := IOVector{
			FilePath: JoinPath(fsName, "a#b#c"),
			Entries: []IOEntry{
				{Size: 1, Data: []byte("a")},
			},
			Policy: policy,
		}
		err = fs.Write(ctx, vector)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidPath))
		err = fs.Read(ctx, &vector)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidPath))
		_, err = SortedList(fs.List(ctx, vector.FilePath))
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidPath))
		err = fs.Delete(ctx, vector.FilePath)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidPath))
	})

	t.Run("cache data", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)
		var counterSet perfcounter.CounterSet
		ctx = perfcounter.WithCounterSet(ctx, &counterSet)

		m := api.Int64Map{
			M: map[int64]int64{
				42: 42,
			},
		}
		data, err := m.Marshal()
		assert.Nil(t, err)
		err = fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: int64(len(data)),
					Data: data,
				},
			},
			Policy: policy,
		})
		assert.Nil(t, err)

		// read with ToCacheData
		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: int64(len(data)),
					ToCacheData: CacheDataConstructor{Decode: func(ctx context.Context, r io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
						bs, err := io.ReadAll(r)
						assert.Nil(t, err)
						if len(data) > 0 {
							assert.Equal(t, bs, data)
						}
						cacheData := allocator.CopyToCacheData(ctx, bs)
						return cacheData, nil
					}},
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, vec)
		assert.Nil(t, err)

		cachedData := vec.Entries[0].CachedData
		assert.NotNil(t, cachedData)
		assert.Equal(t, data, cachedData.Bytes())

		err = m.Unmarshal(vec.Entries[0].CachedData.Bytes())
		assert.NoError(t, err)
		assert.Equal(t, 1, len(m.M))
		assert.Equal(t, int64(42), m.M[42])

		vec.Release()

		// ReadCache
		vec = &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: int64(len(data)),
				},
			},
			Policy: policy,
		}
		err = fs.ReadCache(ctx, vec)
		assert.Nil(t, err)
		if vec.Entries[0].CachedData != nil {
			assert.Equal(t, data, vec.Entries[0].CachedData.Bytes())
		}
		vec.Release()
	})

	t.Run("ignore", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		data := []byte("foo")
		err := fs.Write(ctx, IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: int64(len(data)),
					Data: data,
				},
			},
			Policy: policy,
		})
		assert.Nil(t, err)

		vec := &IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: int64(len(data)),
					done: true,
				},
				{
					Size: int64(len(data)),
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, vec)
		assert.Nil(t, err)
		assert.Nil(t, vec.Entries[0].Data)
		assert.Equal(t, []byte("foo"), vec.Entries[1].Data)
		vec.Release()
	})

	t.Run("named path", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		// write
		err := fs.Write(ctx, IOVector{
			FilePath: JoinPath(fs.Name(), "foo"),
			Entries: []IOEntry{
				{
					Size: 4,
					Data: []byte("1234"),
				},
			},
			Policy: policy,
		})
		assert.Nil(t, err)

		// read
		vec := IOVector{
			FilePath: "foo",
			Entries: []IOEntry{
				{
					Size: -1,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, &vec)
		assert.Nil(t, err)
		assert.Equal(t, []byte("1234"), vec.Entries[0].Data)

		// read with lower named path
		vec = IOVector{
			FilePath: JoinPath(strings.ToLower(fs.Name()), "foo"),
			Entries: []IOEntry{
				{
					Size: -1,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, &vec)
		assert.Nil(t, err)
		assert.Equal(t, []byte("1234"), vec.Entries[0].Data)

		// read with upper named path
		vec = IOVector{
			FilePath: JoinPath(strings.ToUpper(fs.Name()), "foo"),
			Entries: []IOEntry{
				{
					Size: -1,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, &vec)
		assert.Nil(t, err)
		assert.Equal(t, []byte("1234"), vec.Entries[0].Data)

		// bad name
		vec.FilePath = JoinPath(fs.Name()+"abc", "foo")
		err = fs.Read(ctx, &vec)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNoService) || moerr.IsMoErrCode(err, moerr.ErrWrongService))
		err = fs.Write(ctx, vec)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNoService) || moerr.IsMoErrCode(err, moerr.ErrWrongService))
		err = fs.Delete(ctx, vec.FilePath)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrNoService) || moerr.IsMoErrCode(err, moerr.ErrWrongService))
	})

	t.Run("issue6110", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		err := fs.Write(ctx, IOVector{
			FilePath: "path/to/file/foo",
			Entries: []IOEntry{
				{
					Offset: 0,
					Size:   4,
					Data:   []byte("1234"),
				},
			},
			Policy: policy,
		})
		assert.Nil(t, err)
		entries, err := SortedList(fs.List(ctx, JoinPath(fs.Name(), "/path")))
		assert.Nil(t, err)
		assert.Equal(t, 1, len(entries))
		assert.Equal(t, "to", entries[0].Name)
	})

	t.Run("streaming write", func(t *testing.T) {
		ctx := testCtx
		fs := newFS(ctx, fsName)
		defer fs.Close(ctx)

		reader, writer := io.Pipe()
		n := 65536
		defer reader.Close()
		defer writer.Close()

		go func() {
			csvWriter := csv.NewWriter(writer)
			for i := 0; i < n; i++ {
				err := csvWriter.Write([]string{"foo", strconv.Itoa(i)})
				if err != nil {
					writer.CloseWithError(err)
					return
				}
			}
			csvWriter.Flush()
			if err := csvWriter.Error(); err != nil {
				writer.CloseWithError(err)
				return
			}
			writer.Close()
		}()

		filePath := "foo"
		vec := IOVector{
			FilePath: filePath,
			Entries: []IOEntry{
				{
					ReaderForWrite: reader,
					Size:           -1, // must set to -1
				},
			},
			Policy: policy,
		}

		// write
		err := fs.Write(ctx, vec)
		assert.Nil(t, err)

		// read
		vec = IOVector{
			FilePath: filePath,
			Entries: []IOEntry{
				{
					Size: -1,
				},
			},
			Policy: policy,
		}
		err = fs.Read(ctx, &vec)
		assert.Nil(t, err)

		// validate
		buf := new(bytes.Buffer)
		csvWriter := csv.NewWriter(buf)
		for i := 0; i < n; i++ {
			err := csvWriter.Write([]string{"foo", strconv.Itoa(i)})
			assert.Nil(t, err)
		}
		csvWriter.Flush()
		err = csvWriter.Error()
		assert.Nil(t, err)
		assert.Equal(t, buf.Bytes(), vec.Entries[0].Data)

		// write to existed
		vec = IOVector{
			FilePath: filePath,
			Entries: []IOEntry{
				{
					ReaderForWrite: bytes.NewReader([]byte("abc")),
					Size:           -1,
				},
			},
			Policy: policy,
		}
		err = fs.Write(ctx, vec)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists))

		// cancel write
		reader, writer = io.Pipe()
		defer reader.Close()
		defer writer.Close()
		vec = IOVector{
			FilePath: "bar",
			Entries: []IOEntry{
				{
					ReaderForWrite: reader,
					Size:           -1,
				},
			},
			Policy: policy,
		}
		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()
		errCh := make(chan error)
		go func() {
			err := fs.Write(cancelCtx, vec)
			errCh <- err
		}()
		select {
		case err := <-errCh:
			assert.True(t, errors.Is(err, context.Canceled))
		case <-time.After(time.Second * 10):
			t.Fatal("should cancel")
		}

	})

	t.Run("context cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		fs := newFS(testCtx, fsName)
		defer fs.Close(ctx)

		err := fs.Write(ctx, IOVector{
			Policy: policy,
		})
		assert.ErrorIs(t, err, context.Canceled)

		err = fs.Read(ctx, &IOVector{
			Policy: policy,
		})
		assert.ErrorIs(t, err, context.Canceled)

		_, err = SortedList(fs.List(ctx, ""))
		assert.ErrorIs(t, err, context.Canceled)

		err = fs.Delete(ctx, "")
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("NewReader and NewWriter", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		fs := newFS(testCtx, fsName)
		defer fs.Close(ctx)

		rwFS, ok := fs.(ReaderWriterFileService)
		if !ok {
			return
		}

		w, err := rwFS.NewWriter(ctx, "foo")
		assert.Nil(t, err)
		assert.NotNil(t, w)
		_, err = w.Write([]byte("foobarbaz"))
		assert.Nil(t, err)
		assert.Nil(t, w.Close())

		r, err := rwFS.NewReader(ctx, "foo")
		assert.Nil(t, err)
		data, err := io.ReadAll(r)
		assert.Nil(t, err)
		assert.Equal(t, []byte("foobarbaz"), data)
		assert.Nil(t, r.Close())
	})

	t.Run("NewReader and NewWriter error", func(t *testing.T) {
		fs := newFS(testCtx, fsName)
		defer fs.Close(t.Context())

		rwFS, ok := fs.(ReaderWriterFileService)
		if !ok {
			return
		}

		// canceled ctx
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := rwFS.NewReader(ctx, "foo")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		_, err = rwFS.NewWriter(ctx, "foo")
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}

		// bad path
		_, err = rwFS.NewReader(t.Context(), "foo?")
		if !moerr.IsMoErrCode(err, moerr.ErrInvalidPath) {
			t.Fatalf("got %v", err)
		}
		_, err = rwFS.NewWriter(t.Context(), "foo?")
		if !moerr.IsMoErrCode(err, moerr.ErrInvalidPath) {
			t.Fatalf("got %v", err)
		}

		// file not found
		_, err = rwFS.NewReader(t.Context(), "foo")
		if !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			t.Fatalf("got %v", err)
		}

		// write existed
		w, err := rwFS.NewWriter(t.Context(), "foo")
		assert.Nil(t, err)
		_, err = w.Write([]byte("foo"))
		assert.Nil(t, err)
		assert.Nil(t, w.Close())
		_, err = rwFS.NewWriter(t.Context(), "foo")
		if !moerr.IsMoErrCode(err, moerr.ErrFileAlreadyExists) {
			t.Fatalf("got %v", err)
		}

	})

}

type errReader struct{}

var _ io.Reader = errReader{}

func (e errReader) Read(p []byte) (n int, err error) {
	return 0, io.ErrShortWrite
}

func randomCut(data []byte, parts int) [][]byte {
	positions := mrand.Perm(len(data))[:parts-1]
	sort.Ints(positions)
	slices := make([][]byte, 0, parts)
	slices = append(slices, data[:positions[0]])
	for i, pos := range positions {
		if i == len(positions)-1 {
			break
		}
		slices = append(slices, data[pos:positions[i+1]])
	}
	slices = append(slices, data[positions[len(positions)-1]:])
	ret := slices[:0]
	for _, slice := range slices {
		if len(slice) > 0 {
			ret = append(ret, slice)
		}
	}
	return ret
}

func fixedSplit(data []byte, l int) (ret [][]byte) {
	for {
		if len(data) == 0 {
			return
		}
		if len(data) < l {
			ret = append(ret, data)
			return
		}
		ret = append(ret, data[:l])
		data = data[l:]
	}
}
