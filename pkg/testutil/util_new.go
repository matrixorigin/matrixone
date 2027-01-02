// Copyright 2021 Matrix Origin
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

package testutil

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/incrservice"

	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type procConfig struct {
	mp          *mpool.MPool
	mpSet       bool
	fs          fileservice.FileService
	fsSet       bool
	queryClient client.QueryClient
}

// ProcOptions configures a process before its resources are acquired.
type ProcOptions func(*procConfig)

var autoIncrServiceMu sync.Mutex

// WithMPool borrows pool, including an explicit nil, from its caller.
func WithMPool(pool *mpool.MPool) ProcOptions {
	return func(cfg *procConfig) { cfg.mp, cfg.mpSet = pool, true }
}

// WithFileService borrows fs, including an explicit nil, from its caller.
func WithFileService(fs fileservice.FileService) ProcOptions {
	return func(cfg *procConfig) { cfg.fs, cfg.fsSet = fs, true }
}

func WithQueryClient(queryClient client.QueryClient) ProcOptions {
	return func(cfg *procConfig) { cfg.queryClient = queryClient }
}

// NewProcess owns its default resources for t's lifetime. With nil t, the
// caller owns Free, file-service Close and deletion of the default MPool.
// Supplied dependencies remain caller-owned.
func NewProcess(t testing.TB, opts ...ProcOptions) *process.Process {
	cfg := procConfig{}
	for _, opt := range opts {
		opt(&cfg)
	}
	return newProcess(t, "", cfg)
}

// NewPlanProcess gives a planner test memory-backed storage. The process
// borrows the services, so register their cleanup before the process cleanup.
func NewPlanProcess(t testing.TB) *process.Process {
	t.Helper()
	fs := NewFS(nil)
	t.Cleanup(func() { fs.Close(context.Background()) })
	return NewProcess(t, WithFileService(fs))
}

func SetupAutoIncrService(sid string) {
	autoIncrServiceMu.Lock()
	defer autoIncrServiceMu.Unlock()

	rt := runtime.ServiceRuntime(sid)
	if rt == nil {
		rt = runtime.DefaultRuntime()
		runtime.SetupServiceBasedRuntime(sid, rt)
	}
	// An auto-increment service belongs to a service runtime, not to an
	// individual Process. Replacing it for every test Process leaks the old
	// service's background workers and their caches because the runtime is the
	// only owner that could close it.
	if _, ok := rt.GetGlobalVariables(runtime.AutoIncrementService); ok {
		return
	}
	rt.SetGlobalVariables(
		runtime.AutoIncrementService,
		incrservice.NewIncrService(
			"",
			incrservice.NewMemStore(),
			incrservice.Config{}))
}

// ensureAutoIncrService initializes the runtime-owned service without
// replacing an existing instance. Processes are short-lived and are created
// repeatedly by planner tests, while the auto-increment service owns a
// background allocator and must be shared for the lifetime of its runtime.
func ensureAutoIncrService(sid string) {
	rt := runtime.ServiceRuntime(sid)
	if rt == nil {
		rt = runtime.DefaultRuntime()
		runtime.SetupServiceBasedRuntime(sid, rt)
	}
	if v, ok := rt.GetGlobalVariables(runtime.AutoIncrementService); ok && v != nil {
		if _, ok := v.(incrservice.AutoIncrementService); ok {
			return
		}
	}
	SetupAutoIncrService(sid)
}

// NewProcessWithMPool borrows mp and owns the default file service for t's
// lifetime. With nil t, the caller also owns process/file-service cleanup.
func NewProcessWithMPool(t testing.TB, sid string, mp *mpool.MPool) *process.Process {
	return newProcess(t, sid, procConfig{mp: mp, mpSet: true})
}

// NewProcessWithOwnedMPool gives the test lifetime ownership of mp. The pool
// cleanup is registered before the process constructor so process and file
// service cleanup run before the pool is deleted. With nil t, the caller keeps
// ownership and must delete mp explicitly.
func NewProcessWithOwnedMPool(t testing.TB, sid string, mp *mpool.MPool) *process.Process {
	if t != nil && mp != nil {
		t.Cleanup(func() { mpool.DeleteMPool(mp) })
	}
	return NewProcessWithMPool(t, sid, mp)
}

func newProcess(t testing.TB, sid string, cfg procConfig) *process.Process {
	mp, fs := cfg.mp, cfg.fs
	var proc *process.Process
	var releasePool, releaseFS, releaseProcess func()
	ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	complete := false
	defer func() {
		if complete {
			return
		}
		if !cfg.mpSet && mp != nil {
			if releasePool != nil {
				defer releasePool()
			} else {
				defer mpool.DeleteMPool(mp)
			}
		}
		if !cfg.fsSet && fs != nil {
			if releaseFS != nil {
				defer releaseFS()
			} else {
				defer fs.Close(ctx)
			}
		}
		if proc != nil {
			if releaseProcess != nil {
				releaseProcess()
			} else {
				proc.Free()
			}
		}
	}()
	ensureAutoIncrService(sid)
	if !cfg.mpSet {
		mp = mpool.MustNewZeroNoFixed()
		if t != nil {
			captured := mp
			releasePool = sync.OnceFunc(func() { mpool.DeleteMPool(captured) })
			t.Cleanup(releasePool)
		}
	}
	if !cfg.fsSet {
		fs = NewFS(t)
		if t != nil {
			captured := fs
			releaseFS = sync.OnceFunc(func() { captured.Close(ctx) })
			t.Cleanup(releaseFS)
		}
	}
	proc = process.NewTopProcess(ctx, mp, nil, nil, fs, nil, cfg.queryClient, nil, nil, nil, nil)
	if t != nil {
		releaseProcess = sync.OnceFunc(proc.Free)
		t.Cleanup(releaseProcess)
	}
	proc.Base.Lim.Size = 1 << 20
	proc.Base.Lim.BatchRows = 1 << 20
	proc.Base.Lim.BatchSize = 1 << 20
	proc.Base.Lim.ReaderSize = 1 << 20
	proc.Base.SessionInfo.TimeZone = time.Local
	complete = true
	return proc
}

var NewProc = NewProcess

// NewFS returns caller-owned services; register Close immediately after return.
// t chooses temporary local storage, while nil t chooses memory storage.
func NewFS(t testing.TB) *fileservice.FileServices {
	ctx := context.Background()
	services := make([]fileservice.FileService, 0, 3)
	complete := false
	defer func() {
		if !complete {
			for _, fs := range services {
				defer fs.Close(ctx)
			}
		}
	}()
	for _, name := range []string{defines.LocalFileServiceName, defines.SharedFileServiceName, defines.ETLFileServiceName} {
		var fs fileservice.FileService
		var err error
		if t == nil {
			fs, err = fileservice.NewMemoryFS(name, fileservice.DisabledCacheConfig, nil)
		} else if name == defines.ETLFileServiceName {
			fs, err = fileservice.NewLocalETLFS(name, t.TempDir())
		} else {
			fs, err = fileservice.NewLocalFS(ctx, name, t.TempDir(), fileservice.DisabledCacheConfig, nil)
		}
		if err != nil {
			panic(err)
		}
		services = append(services, fs)
	}
	fs, err := fileservice.NewFileServices("", services...)
	if err != nil {
		panic(err)
	}
	complete = true
	return fs
}

func NewSharedFS() fileservice.FileService {
	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	if err != nil {
		panic(err)
	}
	return fs
}

func NewETLFS() fileservice.FileService {
	fs, err := fileservice.NewMemoryFS(defines.ETLFileServiceName, fileservice.DisabledCacheConfig, nil)
	if err != nil {
		panic(err)
	}
	return fs
}

func NewBatch(ts []types.Type, random bool, n int, m *mpool.MPool) *batch.Batch {
	return batch.NewTestBatch(ts, random, n, m, NewVector)
}

func NewBatchWithNulls(ts []types.Type, random bool, n int, m *mpool.MPool) *batch.Batch {
	bat := NewBatch(ts, random, n, m)
	for _, v := range bat.Vecs {
		for j := 0; j < n; j += 2 {
			v.GetNulls().Set(uint64(j))
		}
	}
	return bat
}

func NewBatchWithVectors(vs []*vector.Vector, zs []int64) *batch.Batch {
	bat := batch.NewWithSize(len(vs))
	if len(vs) > 0 {
		bat.SetRowCount(vs[0].Length())
		bat.Vecs = vs
	}
	return bat
}

func NewVector(n int, typ types.Type, m *mpool.MPool, random bool, Values interface{}) *vector.Vector {
	return NewVectorWithNulls(n, typ, m, random, nil, Values)
}

func NewVectorWithNulls(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, values any) *vector.Vector {
	return vector.NewTestVector(n, typ, m, random, nulls, values)
}

func NewTsVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []types.TS) *vector.Vector {
	return vector.NewTestTSVector(n, typ, m, false, nulls, vs)
}

func NewRowidVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []types.Rowid) *vector.Vector {
	return vector.NewTestRowidVector(n, typ, m, false, nulls, vs)
}

func NewBlockidVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []types.Blockid) *vector.Vector {
	return vector.NewTestBlockidVector(n, typ, m, false, nulls, vs)
}

func NewJsonVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []string) *vector.Vector {
	return vector.NewTestJSONVector(n, typ, m, false, nulls, vs)
}

func NewBoolVector(n int, typ types.Type, m *mpool.MPool, _ bool, nulls []bool, vs []bool) *vector.Vector {
	return vector.NewTestBoolVector(n, typ, m, false, nulls, vs)
}

func NewInt8Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []int8) *vector.Vector {
	return vector.NewTestIntegerVector[int8](n, typ, m, random, nulls, vs)
}

func NewInt16Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []int16) *vector.Vector {
	return vector.NewTestIntegerVector[int16](n, typ, m, random, nulls, vs)
}

func NewInt32Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []int32) *vector.Vector {
	return vector.NewTestIntegerVector[int32](n, typ, m, random, nulls, vs)
}

func NewInt64Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []int64) *vector.Vector {
	return vector.NewTestIntegerVector[int64](n, typ, m, random, nulls, vs)
}

func NewUInt8Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint8) *vector.Vector {
	return vector.NewTestIntegerVector[uint8](n, typ, m, random, nulls, vs)
}

func NewUInt16Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint16) *vector.Vector {
	return vector.NewTestIntegerVector[uint16](n, typ, m, random, nulls, vs)
}

func NewUInt32Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint32) *vector.Vector {
	return vector.NewTestIntegerVector[uint32](n, typ, m, random, nulls, vs)
}

func NewUInt64Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []uint64) *vector.Vector {
	return vector.NewTestIntegerVector[uint64](n, typ, m, random, nulls, vs)
}

func NewFloat32Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []float32) *vector.Vector {
	return vector.NewTestFloat32Vector(n, typ, m, random, nulls, vs)
}

func NewFloat64Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []float64) *vector.Vector {
	return vector.NewTestFloat64Vector(n, typ, m, random, nulls, vs)
}

func NewDecimal64Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []types.Decimal64) *vector.Vector {
	return vector.NewTestIntegerVector[types.Decimal64](n, typ, m, random, nulls, vs)
}

func NewDecimal128Vector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []types.Decimal128) *vector.Vector {
	return vector.NewTestDecimal128Vector(n, typ, m, random, nulls, vs)
}

func NewDateVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return vector.NewTestDateVector(n, typ, m, random, nulls, vs)
}

func NewTimeVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return vector.NewTestTimeVector(n, typ, m, random, nulls, vs)
}

func NewDatetimeVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return vector.NewTestDatetimeVector(n, typ, m, random, nulls, vs)
}

func NewTimestampVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return vector.NewTestTimestampVector(n, typ, m, random, nulls, vs)
}

func NewStringVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []string) *vector.Vector {
	return vector.NewTestStringVector(n, typ, m, random, nulls, vs)
}

func NewUUIDVector(n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs []types.Uuid) *vector.Vector {
	return vector.NewTestUUIDVector(n, typ, m, random, nulls, vs)
}

func NewArrayVector[T types.RealNumbers](n int, typ types.Type, m *mpool.MPool, random bool, nulls []bool, vs [][]T) *vector.Vector {
	return vector.NewTestArrayVector(n, typ, m, random, nulls, vs)
}
