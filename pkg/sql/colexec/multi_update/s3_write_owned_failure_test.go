// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package multi_update

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type ownershipFailFS struct{ fileservice.FileService }

func (f *ownershipFailFS) Write(context.Context, fileservice.IOVector) error {
	return errors.New("injected object write failure")
}

type ownershipTrackingBuffer struct {
	*containers.BatchFreeList
	onClose func()
}

func (b *ownershipTrackingBuffer) Close(mp *mpool.MPool) {
	b.onClose()
	b.BatchFreeList.Close(mp)
}

func TestSortAndSyncTombstoneWriteOwnedFailure(t *testing.T) {
	ctx := t.Context()
	enabledHere := fault.Enable()
	t.Cleanup(func() {
		_, _ = fault.RemoveFaultPoint(context.Background(), objectio.FJ_CNFlushSmallObjs)
		if enabledHere {
			fault.Disable()
		}
	})
	require.NoError(t, fault.AddFaultPoint(ctx, objectio.FJ_CNFlushSmallObjs, ":::", "ECHO", 0, "ownership_db", false))
	const pk = "pk"
	pkType := types.T_varchar.ToType()
	attrs, typs := objectio.GetTombstoneSchema(pkType, objectio.HiddenColumnSelection_None)
	table := &planpb.TableDef{
		DbName: "ownership_db", Name: "ownership_table",
		Pkey:          &planpb.PrimaryKeyDef{PkeyColName: pk},
		Name2ColIndex: map[string]int32{pk: 0},
		Cols:          []*planpb.ColDef{{Name: pk, Typ: planpb.Type{Id: int32(types.T_varchar)}}},
	}
	const full = int(objectio.BlockMaxRows)
	for _, tc := range []struct {
		name  string
		rows  int
		owned bool
	}{
		{name: "transferred", rows: full, owned: true},
		{name: "copied", rows: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
			require.NoError(t, err)
			t.Cleanup(func() { fs.Close(context.Background()) })
			proc := testutil.NewProcess(t, testutil.WithFileService(&ownershipFailFS{fs}))

			input := batch.NewWithSchema(true, attrs, typs)
			bats := []*batch.Batch{input}
			t.Cleanup(func() {
				if bats[0] != nil {
					bats[0].Clean(proc.Mp())
				}
			})
			// A full batch lands exactly at the injected threshold so
			// WriteOwned can transfer it. A one-row input takes the copy
			// path and must still flush inside Write.
			payloadSize := colexec.FaultInjectedS3Threshold
			if tc.owned {
				fixedSize := full * (typs[0].TypeSize() + pkType.TypeSize())
				payloadSize = (payloadSize - fixedSize) / (full / 2)
			}
			payload := []byte(strings.Repeat("x", payloadSize))
			for i := range tc.rows {
				require.NoError(t, vector.AppendFixed(input.Vecs[0], types.RandomRowid(), false, proc.Mp()))
				var value []byte
				if !tc.owned || i < full/2 {
					value = payload
				}
				require.NoError(t, vector.AppendBytes(input.Vecs[1], value, false, proc.Mp()))
			}
			input.SetRowCount(tc.rows)

			seenClose, retained := false, false
			buf := &ownershipTrackingBuffer{BatchFreeList: containers.NewBatchFreeList(nil, nil, true)}
			buf.onClose = func() { seenClose = true; retained = bats[0] != nil }
			writer := &s3WriterDelegate{}
			err = writer.sortAndSyncTombstones(proc, table, process.NewTempAnalyzer(), 0, bats, ioutil.WithBuffer(buf, true))
			require.ErrorContains(t, err, "injected object write failure")
			require.True(t, seenClose, "the sinker closes after the failed write")
			require.Equal(t, !tc.owned, retained, "the caller keeps only batches whose ownership was not transferred")
			require.Nil(t, bats[0], "both owners release their batches")
		})
	}
}

type cleanupTestLockService struct {
	lockservice.LockService
	id string
}

func (s cleanupTestLockService) GetConfig() lockservice.Config {
	return lockservice.Config{ServiceID: s.id}
}

type cleanupTestSharedFS struct {
	fileservice.FileService
	failDelete atomic.Bool
}

func (f *cleanupTestSharedFS) Delete(ctx context.Context, names ...string) error {
	if f.failDelete.Load() {
		return errors.New("injected shared storage outage")
	}
	return f.FileService.Delete(ctx, names...)
}

func TestMultiUpdateFreeRetriesUnpublishedSpillAfterCNRestart(t *testing.T) {
	ctx := t.Context()
	id := t.Name()
	fs := &cleanupTestSharedFS{FileService: testutil.NewSharedFS()}
	t.Cleanup(func() { fs.Close(context.Background()) })
	proc := testutil.NewProcess(t, testutil.WithFileService(fs))
	proc.Base.LockService = cleanupTestLockService{id: id}
	root := t.TempDir()

	startCN := func() (*stopper.Stopper, *colexec.Server) {
		runtime.SetupServiceBasedRuntime(id, runtime.NewRuntime(metadata.ServiceType_CN, id, nil))
		local, err := fileservice.NewLocalFS(ctx, defines.LocalFileServiceName, root, fileservice.DisabledCacheConfig, nil)
		require.NoError(t, err)
		st := stopper.NewStopper(id)
		t.Cleanup(func() {
			st.Stop()
			local.Close(context.Background())
		})
		srv := colexec.NewServer(id)
		require.NoError(t, srv.StartCNS3Cleanup(st, id, local, fs))
		return st, srv
	}
	st, oldServer := startCN()
	listObjects := func() []string {
		files, err := fileservice.SortedList(fs.List(ctx, ""))
		require.NoError(t, err)
		names := make([]string, 0, len(files))
		for _, file := range files {
			if !file.IsDir {
				names = append(names, file.Name)
			}
		}
		return names
	}

	typ := types.New(types.T_varchar, 256, 0)
	table := &planpb.TableDef{
		Name: "cleanup_table",
		Pkey: &planpb.PrimaryKeyDef{PkeyColName: "absent"},
		Cols: []*planpb.ColDef{{Name: "v", Typ: planpb.Type{Id: int32(types.T_varchar), Width: 256}}},
	}
	s3Writer := colexec.NewCNS3DataWriter(proc.Mp(), fs, table, 64, false, colexec.WithCNS3SpillCleanup(id))
	input := batch.NewWithSchema(false, []string{"v"}, []types.Type{typ})
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	require.NoError(t, vector.AppendBytes(input.Vecs[0], []byte(strings.Repeat("x", 80)), false, proc.Mp()))
	input.SetRowCount(1)
	require.NoError(t, s3Writer.Write(ctx, input))
	published, err := s3Writer.Sync(ctx)
	require.NoError(t, err)
	require.Len(t, published, 1)
	publishedName := published[0].ObjectName().String()
	s3Writer.Reset()
	require.NoError(t, s3Writer.Write(ctx, input))
	require.Len(t, listObjects(), 2, "one published object and one unpublished spill")

	fs.failDelete.Store(true)
	st.Stop()
	// A late operator cleanup still belongs to the service that created
	// the writer even if its runtime registration has been replaced.
	runtime.SetupServiceBasedRuntime(id, runtime.NewRuntime(metadata.ServiceType_CN, id, nil))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	proc.Ctx = canceled
	update := &MultiUpdate{ctr: container{s3Writer: &s3WriterDelegate{
		insertSinkers: []*colexec.CNS3Writer{s3Writer},
	}}}
	update.Free(proc, true, context.Canceled)
	require.Nil(t, update.ctr.s3Writer)
	require.NoError(t, oldServer.FlushCNS3Cleanup())
	require.Len(t, listObjects(), 2, "the old CN cannot delete during the outage")
	sharedRecords, err := fileservice.SortedList(fs.List(ctx, "cn-spill-cleanup"))
	require.NoError(t, err)
	require.Empty(t, sharedRecords)

	fs.failDelete.Store(false)
	startCN()
	require.Eventually(t, func() bool {
		files, listErr := fileservice.SortedList(fs.List(ctx, ""))
		if listErr != nil {
			return false
		}
		var count int
		for _, file := range files {
			if !file.IsDir {
				if file.Name != publishedName {
					return false
				}
				count++
			}
		}
		return count == 1
	}, 5*time.Second, 10*time.Millisecond)
}
