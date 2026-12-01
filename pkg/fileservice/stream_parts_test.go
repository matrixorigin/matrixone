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
	"context"
	"io"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"
)

const testStreamPart = 8 << 20

// partRecordingStorage records the ranges read of its ObjectStorage and the bytes their bodies
// gave. With noSize it tells no object size and answers a range past the object's end
// with "range not satisfiable", as MinIO does.
type partRecordingStorage struct {
	ObjectStorage
	noSize    bool
	delivered atomic.Int64

	mu     sync.Mutex
	ranges [][2]int64
}

func (p *partRecordingStorage) Read(ctx context.Context, key string, min, max *int64) (io.ReadCloser, error) {
	end := int64(-1)
	if max != nil {
		end = *max
	}
	p.mu.Lock()
	p.ranges = append(p.ranges, [2]int64{*min, end})
	p.mu.Unlock()
	if p.noSize {
		size, err := p.ObjectStorage.Stat(ctx, key)
		if err != nil {
			return nil, err
		}
		if *min >= size && size > 0 {
			return nil, minio.ErrorResponse{StatusCode: http.StatusRequestedRangeNotSatisfiable, Code: "InvalidRange"}
		}
		ctx = context.WithValue(ctx, objectSizeKey{}, struct{}{})
	}
	r, err := p.ObjectStorage.Read(ctx, key, min, max)
	if err != nil {
		return nil, err
	}
	return &readCloser{
		r: readerFunc(func(b []byte) (int, error) {
			n, err := r.Read(b)
			p.delivered.Add(int64(n))
			return n, err
		}),
		closeFunc: r.Close,
	}, nil
}

func (p *partRecordingStorage) reads() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.ranges)
}

// newStreamPartFS returns an S3FS on a disk object storage whose reads p records, with an
// object of each size named by it.
func newStreamPartFS(t *testing.T, sizes ...int) (*S3FS, *partRecordingStorage, map[int][]byte) {
	fs, _ := newRoomFS(t, 64, nil, 0)
	objects := make(map[int][]byte)
	for _, size := range sizes {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(i*7 + i/1021)
		}
		objects[size] = data
		require.NoError(t, fs.Write(context.Background(), IOVector{FilePath: strconv.Itoa(size),
			Entries: []IOEntry{{Size: int64(size), Data: data}}, Policy: SkipAllCache}))
	}
	p := &partRecordingStorage{ObjectStorage: fs.server.raw}
	fs.server.raw = p
	return fs, p, objects
}

// A stream of an object reads it in parts: at most two before the caller reads, none
// after an early close, which frees every charge. Control: whole reads of every size,
// known or unknown, also without an object size in the response and with the cache
// directory not writable, give the object's bytes.
func TestStreamReadsBoundedParts(t *testing.T) {
	ctx := context.Background()
	t.Run("spools at most two parts before the caller reads", func(t *testing.T) {
		fs, p, _ := newStreamPartFS(t, 4*testStreamPart)
		r := openStream(t, ctx, fs, strconv.Itoa(4*testStreamPart), 0, -1)
		defer r.Close()
		require.Never(t, func() bool { return p.delivered.Load() > 2*testStreamPart },
			300*time.Millisecond, 10*time.Millisecond, "the stream read more than two parts before its caller read a byte")
		require.LessOrEqual(t, p.reads(), 2)
	})
	t.Run("early close requests no more parts", func(t *testing.T) {
		fs, p, objects := newStreamPartFS(t, 4*testStreamPart)
		r := openStream(t, ctx, fs, strconv.Itoa(4*testStreamPart), 0, -1)
		b := make([]byte, 10)
		_, err := io.ReadFull(r, b)
		require.NoError(t, err)
		require.Equal(t, objects[4*testStreamPart][:10], b)
		require.NoError(t, r.Close())
		reads := p.reads()
		require.LessOrEqual(t, reads, 2)
		time.Sleep(50 * time.Millisecond)
		require.Equal(t, reads, p.reads())
		require.Equal(t, [2]int64{}, fs.server.memoryInUse())
		require.Zero(t, heldRoom(fs.server))
	})
	t.Run("reads without memory when the budget is taken", func(t *testing.T) {
		fs, _, objects := newStreamPartFS(t, 3*testStreamPart+7)
		fs.server.memoryLimit = 64 << 20
		budget := fs.server.memoryBudget()
		require.True(t, fs.server.takeMemory(budget, foregroundRequest))
		defer fs.server.freeMemory(budget, foregroundRequest)
		for _, size := range []int64{-1, 3*testStreamPart + 7} {
			type result struct {
				r   io.ReadCloser
				got []byte
				err error
			}
			done := make(chan result, 1)
			go func() {
				var res result
				vec := &IOVector{FilePath: strconv.Itoa(3*testStreamPart + 7), Policy: SkipAllCache,
					Entries: []IOEntry{{Size: size, ReadCloserForRead: &res.r}}}
				if res.err = fs.Read(ctx, vec); res.err == nil {
					res.got, res.err = io.ReadAll(res.r)
				}
				done <- res
			}()
			var res result
			select {
			case res = <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("a stream blocked on memory the budget does not have")
			}
			require.NoError(t, res.err)
			require.Equal(t, objects[3*testStreamPart+7], res.got)
			require.Equal(t, [2]int64{budget, 0}, fs.server.memoryInUse(), "a stream reads ahead only within the budget")
			require.NoError(t, res.r.Close())
		}
	})
	sizes := []int{0, 1, testStreamPart - 1, testStreamPart, testStreamPart + 1, 3*testStreamPart + 7}
	for _, mode := range []string{"sized", "no size", "unwritable cache"} {
		t.Run(mode, func(t *testing.T) {
			fs, p, objects := newStreamPartFS(t, sizes...)
			p.noSize = mode == "no size"
			if mode == "unwritable cache" {
				require.NoError(t, os.Chmod(fs.diskCache.path, 0o500))
				t.Cleanup(func() { _ = os.Chmod(fs.diskCache.path, 0o700) })
			}
			for _, size := range sizes {
				data := objects[size]
				for _, c := range []struct{ offset, size int64 }{{0, -1}, {int64(size), -1}, {0, int64(size)}, {int64(size / 2), -1}} {
					// MinIO answers a read from the end of an object that has bytes as
					// not satisfiable, which the read returns.
					if c.size == 0 || p.noSize && c.offset == int64(size) && size > 0 {
						continue
					}
					r := openStream(t, ctx, fs, strconv.Itoa(size), c.offset, c.size)
					got, err := io.ReadAll(r)
					require.NoError(t, err, "size %d at %d of %d", c.size, c.offset, size)
					require.NoError(t, r.Close())
					want := data[c.offset:]
					if c.size > 0 {
						want = data[c.offset : c.offset+c.size]
					}
					require.Equal(t, len(want), len(got), "size %d at %d of %d", c.size, c.offset, size)
					require.Equal(t, want, got, "size %d at %d of %d", c.size, c.offset, size)
					require.Equal(t, [2]int64{}, fs.server.memoryInUse())
				}
			}
		})
	}
}
