// Copyright 2025 Matrix Origin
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

package disttae

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	txnclient "github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/stretchr/testify/require"
)

func TestLatestPartitionLookupSharesReaders(t *testing.T) {
	key := [2]uint64{10, 42}
	part := &logtailreplay.Partition{}
	e := &Engine{partitions: map[[2]uint64]*logtailreplay.Partition{key: part}}
	e.RLock()
	locked, received := true, false
	done := make(chan *logtailreplay.Partition, 1)
	go func() { done <- e.GetOrCreateLatestPart(t.Context(), 7, key[0], key[1]) }()
	defer func() {
		if locked {
			e.RUnlock()
		}
		if !received {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("partition lookup did not exit")
			}
		}
	}()
	select {
	case got := <-done:
		received = true
		require.Same(t, part, got)
	case <-time.After(5 * time.Second):
		t.Fatal("a cached partition lookup waited for another reader")
	}
	e.RUnlock()
	locked = false
	// A present nil is distinct from a missing entry and remains unchanged.
	e.partitions[key] = nil
	require.Nil(t, e.GetOrCreateLatestPart(t.Context(), 7, key[0], key[1]))
}

func TestLatestPartitionConcurrentCreationAndReuse(t *testing.T) {
	e := &Engine{partitions: make(map[[2]uint64]*logtailreplay.Partition)}
	const workers = 16
	parts := make([]*logtailreplay.Partition, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range parts {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			parts[i] = e.GetOrCreateLatestPart(t.Context(), 7, 10, 42)
		}(i)
	}
	close(start)
	wg.Wait()
	require.NotNil(t, parts[0])
	for _, part := range parts[1:] {
		require.Same(t, parts[0], part)
	}
	e.Lock()
	delete(e.partitions, [2]uint64{10, 42})
	e.Unlock()
	replacement := e.GetOrCreateLatestPart(t.Context(), 7, 10, 42)
	require.NotSame(t, parts[0], replacement)
	require.NotNil(t, parts[0].Snapshot(), "an existing borrower keeps its old partition alive")
}

// minimal mock cluster for tn handler wiring
type mockCluster struct{}

func (m mockCluster) GetCNService(selector clusterservice.Selector, apply func(metadata.CNService) bool) {
	apply(metadata.CNService{ServiceID: "not-exist"})
}
func (m mockCluster) GetTNService(selector clusterservice.Selector, apply func(metadata.TNService) bool) {
}
func (m mockCluster) GetAllTNServices() []metadata.TNService { return nil }
func (m mockCluster) GetCNServiceWithoutWorkingState(selector clusterservice.Selector, apply func(metadata.CNService) bool) {
}
func (m mockCluster) ForceRefresh(sync bool)                               {}
func (m mockCluster) Close()                                               {}
func (m mockCluster) DebugUpdateCNLabel(string, map[string][]string) error { return nil }
func (m mockCluster) DebugUpdateCNWorkState(string, int) error             { return nil }
func (m mockCluster) RemoveCN(string)                                      {}
func (m mockCluster) AddCN(metadata.CNService)                             {}
func (m mockCluster) UpdateCN(metadata.CNService)                          {}

type mockClusterWithTN struct {
	mockCluster
	service metadata.TNService
}

func (m *mockClusterWithTN) GetTNService(
	selector clusterservice.Selector,
	apply func(metadata.TNService) bool,
) {
	apply(m.service)
}

func (m *mockClusterWithTN) GetAllTNServices() []metadata.TNService {
	return []metadata.TNService{m.service}
}

type snapshotReadTxnSender struct {
	calls       int
	hadDeadline bool
}

func (s *snapshotReadTxnSender) Send(
	ctx context.Context,
	requests []txn.TxnRequest,
) (*rpc.SendResult, error) {
	s.calls++
	_, s.hadDeadline = ctx.Deadline()

	payload, err := (&cmd_util.SnapshotReadResp{Succeed: true}).MarshalBinary()
	if err != nil {
		return nil, err
	}
	responses := make([]txn.TxnResponse, 0, len(requests))
	for _, request := range requests {
		responses = append(responses, txn.TxnResponse{
			Txn:    &request.Txn,
			Method: request.Method,
			Flag:   request.Flag,
			CNOpResponse: &txn.CNOpResponse{
				Payload: payload,
			},
		})
	}
	return &rpc.SendResult{Responses: responses}, nil
}

func (s *snapshotReadTxnSender) Close() error { return nil }

func Test_requestSnapshotRead_Smoke(t *testing.T) {
	ctx := context.Background()

	// register a mock cluster service to avoid panic
	runtime.ServiceRuntime("").SetGlobalVariables(runtime.ClusterService, mockCluster{})

	// build a minimal process for the table
	proc := testutil.NewProc(t)
	// set a benign account name for session info
	proc.Base.SessionInfo.Account = "sys"

	tbl := &txnTable{}
	tbl.proc.Store(proc)

	// A zero ts is acceptable for this no-TN response test.
	ts := types.BuildTS(0, 0)
	response, err := RequestSnapshotRead(ctx, tbl, &ts)
	require.NoError(t, err)
	resp, ok := response.(*cmd_util.SnapshotReadResp)
	require.True(t, ok)
	require.False(t, resp.Succeed)
}

func TestRequestSnapshotReadUntilReadyRetriesTemporaryCheckpointLag(t *testing.T) {
	oldRequestSnapshotRead := RequestSnapshotRead
	defer func() { RequestSnapshotRead = oldRequestSnapshotRead }()

	calls := 0
	RequestSnapshotRead = func(
		context.Context,
		*txnTable,
		*types.TS,
	) (any, error) {
		calls++
		return &cmd_util.SnapshotReadResp{Succeed: calls > 1}, nil
	}

	ts := types.BuildTS(10, 0)
	resp, err := requestSnapshotReadUntilReady(
		context.Background(),
		&txnTable{},
		&ts,
		time.Nanosecond,
		time.Second,
	)
	require.NoError(t, err)
	require.True(t, resp.Succeed)
	require.Equal(t, 2, calls)
}

func TestRequestSnapshotReadUntilReadyAddsDeadlineForTxnRequest(t *testing.T) {
	rt := runtime.ServiceRuntime("")
	oldCluster, hadOldCluster := rt.GetGlobalVariables(runtime.ClusterService)
	cluster := &mockClusterWithTN{service: metadata.TNService{
		TxnServiceAddress: "tn-test-address",
		Shards: []metadata.TNShard{{
			TNShardRecord: metadata.TNShardRecord{ShardID: 1},
			ReplicaID:     1,
		}},
	}}
	rt.SetGlobalVariables(runtime.ClusterService, cluster)
	t.Cleanup(func() {
		if hadOldCluster {
			rt.SetGlobalVariables(runtime.ClusterService, oldCluster)
		} else {
			rt.CompareAndDeleteGlobalVariables(runtime.ClusterService, cluster)
		}
	})

	sender := &snapshotReadTxnSender{}
	client := txnclient.NewTxnClient("", sender)
	client.Resume()
	t.Cleanup(func() { require.NoError(t, client.Close()) })

	createCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	txnOp, err := client.New(createCtx, types.BuildTS(0, 0).ToTimestamp())
	require.NoError(t, err)

	proc := testutil.NewProc(t)
	proc.Base.TxnClient = client
	proc.Base.TxnOperator = txnOp
	tbl := &txnTable{}
	tbl.proc.Store(proc)

	ts := types.BuildTS(10, 0)
	resp, err := requestSnapshotReadUntilReady(
		context.Background(),
		tbl,
		&ts,
		time.Millisecond,
		time.Second,
	)
	require.NoError(t, err)
	require.True(t, resp.Succeed)
	require.Equal(t, 1, sender.calls)
	require.True(t, sender.hadDeadline)
}

func TestRequestSnapshotReadUntilReadyBoundsCheckpointLag(t *testing.T) {
	oldRequestSnapshotRead := RequestSnapshotRead
	defer func() { RequestSnapshotRead = oldRequestSnapshotRead }()

	RequestSnapshotRead = func(
		context.Context,
		*txnTable,
		*types.TS,
	) (any, error) {
		return &cmd_util.SnapshotReadResp{Succeed: false}, nil
	}

	ts := types.BuildTS(10, 0)
	_, err := requestSnapshotReadUntilReady(
		context.Background(),
		&txnTable{},
		&ts,
		time.Millisecond,
		20*time.Millisecond,
	)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrServiceUnavailable), err)
}

func TestRequestSnapshotReadUntilReadyUsesCallerDeadlineForCheckpointLag(t *testing.T) {
	oldRequestSnapshotRead := RequestSnapshotRead
	defer func() { RequestSnapshotRead = oldRequestSnapshotRead }()

	calls := 0
	RequestSnapshotRead = func(
		context.Context,
		*txnTable,
		*types.TS,
	) (any, error) {
		calls++
		return &cmd_util.SnapshotReadResp{Succeed: calls > 4}, nil
	}

	ts := types.BuildTS(10, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := requestSnapshotReadUntilReady(
		ctx,
		&txnTable{},
		&ts,
		10*time.Millisecond,
		20*time.Millisecond,
	)
	require.NoError(t, err)
	require.True(t, resp.Succeed)
	require.Equal(t, 5, calls)
}

func TestRequestSnapshotReadUntilReadyDoesNotCancelReadyRequestAtRetryTimeout(t *testing.T) {
	oldRequestSnapshotRead := RequestSnapshotRead
	defer func() { RequestSnapshotRead = oldRequestSnapshotRead }()

	RequestSnapshotRead = func(
		ctx context.Context,
		_ *txnTable,
		_ *types.TS,
	) (any, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(40 * time.Millisecond):
			return &cmd_util.SnapshotReadResp{Succeed: true}, nil
		}
	}

	ts := types.BuildTS(10, 0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := requestSnapshotReadUntilReady(
		ctx,
		&txnTable{},
		&ts,
		time.Hour,
		20*time.Millisecond,
	)
	require.NoError(t, err)
	require.True(t, resp.Succeed)
}

func TestRequestSnapshotReadUntilReadyHonorsCallerCancellation(t *testing.T) {
	oldRequestSnapshotRead := RequestSnapshotRead
	defer func() { RequestSnapshotRead = oldRequestSnapshotRead }()

	RequestSnapshotRead = func(
		context.Context,
		*txnTable,
		*types.TS,
	) (any, error) {
		return &cmd_util.SnapshotReadResp{Succeed: false}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ts := types.BuildTS(10, 0)
	_, err := requestSnapshotReadUntilReady(
		ctx,
		&txnTable{},
		&ts,
		time.Hour,
		time.Hour,
	)
	require.ErrorIs(t, err, context.Canceled)
}

func TestRequestSnapshotReadUntilReadyDoesNotRetryRequestError(t *testing.T) {
	oldRequestSnapshotRead := RequestSnapshotRead
	defer func() { RequestSnapshotRead = oldRequestSnapshotRead }()

	requestErr := errors.New("snapshot read failed")
	calls := 0
	RequestSnapshotRead = func(
		context.Context,
		*txnTable,
		*types.TS,
	) (any, error) {
		calls++
		return nil, requestErr
	}

	ts := types.BuildTS(10, 0)
	_, err := requestSnapshotReadUntilReady(
		context.Background(),
		&txnTable{},
		&ts,
		time.Nanosecond,
		time.Second,
	)
	require.ErrorIs(t, err, requestErr)
	require.Equal(t, 1, calls)
}

func TestSnapshotCheckpointsCanServe(t *testing.T) {
	newEntry := func(
		start, end types.TS,
		entryType checkpoint.EntryType,
	) *checkpoint.CheckpointEntry {
		return checkpoint.NewCheckpointEntry("", start, end, entryType)
	}

	t0 := types.BuildTS(0, 0)
	t5 := types.BuildTS(5, 0)
	t6 := t5.Next()
	t10 := types.BuildTS(10, 0)
	t20 := types.BuildTS(20, 0)
	t30 := types.BuildTS(30, 0)
	t40 := types.BuildTS(40, 0)

	tests := []struct {
		name    string
		entries []*checkpoint.CheckpointEntry
		ts      types.TS
		want    bool
	}{
		{name: "empty", ts: t10},
		{name: "coverage ends before snapshot", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Incremental)}, ts: t10},
		{name: "single covering checkpoint", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "missing incremental prefix", entries: []*checkpoint.CheckpointEntry{newEntry(t5, t20, checkpoint.ET_Incremental)}, ts: t10},
		{name: "global boundary", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Global), newEntry(t5, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "global next boundary", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Global), newEntry(t6, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "compacted boundary", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Compacted), newEntry(t5, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "compacted next boundary", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Compacted), newEntry(t6, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "incremental boundary", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Incremental), newEntry(t6, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "predecessor retained before global", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Incremental), newEntry(t0, t6, checkpoint.ET_Global), newEntry(t6, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "compacted predecessor retained before global", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Compacted), newEntry(t0, t6, checkpoint.ET_Global), newEntry(t6, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "global compacted continuation", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Global), newEntry(t0, t10, checkpoint.ET_Compacted), newEntry(t10, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "predecessor global compacted continuation", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Incremental), newEntry(t0, t6, checkpoint.ET_Global), newEntry(t0, t10, checkpoint.ET_Compacted), newEntry(t10, t20, checkpoint.ET_Incremental)}, ts: t10, want: true},
		{name: "tied end incremental before compacted continuation", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Global), newEntry(t5, t10, checkpoint.ET_Incremental), newEntry(t10.Next(), t20, checkpoint.ET_Incremental), newEntry(t0, t20, checkpoint.ET_Compacted), newEntry(t20.Next(), t40, checkpoint.ET_Incremental)}, ts: t30, want: true},
		{name: "compacted continuation after complete incremental prefix", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Incremental), newEntry(t0, t20, checkpoint.ET_Compacted)}, ts: t10, want: true},
		{name: "multiple predecessors before global", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Incremental), newEntry(t6, t10, checkpoint.ET_Incremental), newEntry(t0, t20, checkpoint.ET_Global)}, ts: t10},
		{name: "non-leading compacted supplies authoritative base", entries: []*checkpoint.CheckpointEntry{newEntry(t5, t10, checkpoint.ET_Incremental), newEntry(t0, t20, checkpoint.ET_Compacted)}, ts: t10, want: true},
		{name: "gap before compacted continuation", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Incremental), newEntry(t10, t20, checkpoint.ET_Compacted)}, ts: t10},
		{name: "gap", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Incremental), newEntry(t10, t20, checkpoint.ET_Incremental)}, ts: t10},
		{name: "gap after global", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Global), newEntry(t10, t20, checkpoint.ET_Incremental)}, ts: t10},
		{name: "gap after compacted", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Compacted), newEntry(t10, t20, checkpoint.ET_Incremental)}, ts: t10},
		{name: "gap after global compacted continuation", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Global), newEntry(t0, t10, checkpoint.ET_Compacted), newEntry(t20, t20, checkpoint.ET_Incremental)}, ts: t10},
		{name: "shared incremental boundary", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Incremental), newEntry(t5, t20, checkpoint.ET_Incremental)}, ts: t10},
		{name: "overlap", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t10, checkpoint.ET_Incremental), newEntry(t5, t20, checkpoint.ET_Incremental)}, ts: t10},
		{name: "out of order", entries: []*checkpoint.CheckpointEntry{newEntry(t10, t20, checkpoint.ET_Incremental), newEntry(t0, t5, checkpoint.ET_Incremental)}, ts: t10},
		{name: "nil checkpoint", entries: []*checkpoint.CheckpointEntry{nil}, ts: t10},
		{name: "invalid global start", entries: []*checkpoint.CheckpointEntry{newEntry(t5, t20, checkpoint.ET_Global)}, ts: t10},
		{name: "backup checkpoint", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t20, checkpoint.ET_Backup)}, ts: t10},
		{name: "multiple global checkpoints", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Global), newEntry(t0, t20, checkpoint.ET_Global)}, ts: t10},
		{name: "multiple compacted", entries: []*checkpoint.CheckpointEntry{newEntry(t0, t5, checkpoint.ET_Compacted), newEntry(t0, t20, checkpoint.ET_Compacted)}, ts: t10},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, snapshotCheckpointsCanServe(test.entries, test.ts))
		})
	}
}

func TestParseSnapshotCheckpointEntries(t *testing.T) {
	t0 := types.BuildTS(0, 0).ToTimestamp()
	t5 := types.BuildTS(5, 0).ToTimestamp()
	t5TS := types.BuildTS(5, 0)
	t6 := t5TS.Next().ToTimestamp()
	t10 := types.BuildTS(10, 0).ToTimestamp()

	tests := []struct {
		name    string
		resp    *cmd_util.SnapshotReadResp
		wantLen int
		wantMin types.TS
		wantMax types.TS
		wantErr string
	}{
		{name: "nil response", wantErr: "not ready"},
		{name: "lag response", resp: &cmd_util.SnapshotReadResp{}, wantErr: "not ready"},
		{name: "successful empty", resp: &cmd_util.SnapshotReadResp{Succeed: true}, wantMin: types.MaxTs()},
		{name: "nil entry", resp: &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{nil}}, wantErr: "index 0"},
		{name: "nil start", resp: &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{{End: &t5}}}, wantErr: "index 0"},
		{name: "nil end", resp: &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{{Start: &t0}}}, wantErr: "index 0"},
		{name: "inverted range", resp: &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{{Start: &t10, End: &t5, EntryType: int32(checkpoint.ET_Incremental)}}}, wantErr: "invalid checkpoint range"},
		{name: "unsupported type", resp: &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{{Start: &t0, End: &t5, EntryType: int32(checkpoint.ET_Backup)}}}, wantErr: "unsupported checkpoint type"},
		{name: "gapped chain", resp: &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{{Start: &t0, End: &t5, EntryType: int32(checkpoint.ET_Incremental)}, {Start: &t10, End: &t10, EntryType: int32(checkpoint.ET_Incremental)}}}, wantErr: "gap or overlap"},
		{name: "valid chain", resp: &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{{Start: &t0, End: &t5, EntryType: int32(checkpoint.ET_Incremental)}, {Start: &t6, End: &t10, EntryType: int32(checkpoint.ET_Incremental)}}}, wantLen: 2, wantMin: types.TimestampToTS(t0), wantMax: types.TimestampToTS(t10)},
		{name: "valid global compacted chain", resp: &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{{Start: &t0, End: &t5, EntryType: int32(checkpoint.ET_Global)}, {Start: &t0, End: &t10, EntryType: int32(checkpoint.ET_Compacted)}}}, wantLen: 2, wantMin: types.TimestampToTS(t0), wantMax: types.TimestampToTS(t10)},
		{name: "valid incremental compacted chain", resp: &cmd_util.SnapshotReadResp{Succeed: true, Entries: []*cmd_util.CheckpointEntryResp{{Start: &t5, End: &t5, EntryType: int32(checkpoint.ET_Incremental)}, {Start: &t0, End: &t10, EntryType: int32(checkpoint.ET_Compacted)}}}, wantLen: 2, wantMin: types.TimestampToTS(t0), wantMax: types.TimestampToTS(t10)},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			entries, minTS, maxTS, err := parseSnapshotCheckpointEntries(test.resp)
			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
				require.Nil(t, entries)
				return
			}
			require.NoError(t, err)
			require.Len(t, entries, test.wantLen)
			require.Equal(t, test.wantMin, minTS)
			require.Equal(t, test.wantMax, maxTS)
		})
	}
}

func TestGetOrCreateSnapPartRejectsSuccessfulCheckpointGap(t *testing.T) {
	oldRequestSnapshotRead := RequestSnapshotRead
	defer func() { RequestSnapshotRead = oldRequestSnapshotRead }()

	calls := 0
	RequestSnapshotRead = func(
		context.Context,
		*txnTable,
		*types.TS,
	) (any, error) {
		calls++
		start1 := types.BuildTS(0, 0).ToTimestamp()
		end1 := types.BuildTS(5, 0).ToTimestamp()
		start2 := types.BuildTS(10, 0).ToTimestamp()
		end2 := types.BuildTS(20, 0).ToTimestamp()
		return &cmd_util.SnapshotReadResp{
			Succeed: true,
			Entries: []*cmd_util.CheckpointEntryResp{
				{Start: &start1, End: &end1, EntryType: int32(checkpoint.ET_Incremental)},
				{Start: &start2, End: &end2, EntryType: int32(checkpoint.ET_Incremental)},
			},
		}, nil
	}

	tbl := newTxnTableForTest()
	tbl.tableId = 42
	tbl.tableName = "t"
	ts := types.BuildTS(10, 0)
	_, err := tbl.eng.(*Engine).getOrCreateSnapPartBy(context.Background(), tbl, ts)
	require.ErrorContains(t, err, "checkpoint gap or overlap")
	require.Equal(t, 1, calls, "a successful but gapped response is not temporary lag")
}

func TestGetOrCreateSnapPartRejectsMissingCheckpointPrefix(t *testing.T) {
	oldRequestSnapshotRead := RequestSnapshotRead
	defer func() { RequestSnapshotRead = oldRequestSnapshotRead }()

	calls := 0
	RequestSnapshotRead = func(
		context.Context,
		*txnTable,
		*types.TS,
	) (any, error) {
		calls++
		start := types.BuildTS(5, 0).ToTimestamp()
		end := types.BuildTS(20, 0).ToTimestamp()
		return &cmd_util.SnapshotReadResp{
			Succeed: true,
			Entries: []*cmd_util.CheckpointEntryResp{{
				Start:     &start,
				End:       &end,
				EntryType: int32(checkpoint.ET_Incremental),
			}},
		}, nil
	}

	tbl := newTxnTableForTest()
	tbl.tableId = 42
	tbl.tableName = "t"
	ts := types.BuildTS(10, 0)
	_, err := tbl.eng.(*Engine).getOrCreateSnapPartBy(context.Background(), tbl, ts)
	require.ErrorContains(t, err, "No available checkpoints for snapshot read")
	require.Equal(t, 1, calls, "a successful malformed response is not temporary lag")
}

func TestCatalogBootstrapReleasesTuples(t *testing.T) {
	sid := t.Name()
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(sid, rt)
	t.Cleanup(func() { runtime.CompareAndDeleteServiceBasedRuntime(sid, rt) })
	catalog.SetupDefines(sid)
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	packer := types.NewPacker()
	t.Cleanup(packer.Close)
	e := &Engine{service: sid, mp: mp, packerPool: fileservice.NewPool(1, func() *types.Packer { return packer }, (*types.Packer).Reset, nil)}
	t.Cleanup(func() { e.catalog.Load().CloseSchemaCache() })
	require.NoError(t, e.init(t.Context()))
	tables := e.partitions[[2]uint64{catalog.MO_CATALOG_ID, catalog.MO_TABLES_ID}].Snapshot()
	// Rebuild the catalog before reading the previous generation.
	require.NoError(t, e.init(t.Context()))
	require.Zero(t, mp.CurrNB())
	rows := tables.NewRowsIter(types.MaxTs(), nil, false)
	defer rows.Close()
	var names []string
	for rows.Next() {
		entry := rows.Entry()
		names = append(names, entry.Batch.Vecs[cache.MO_OFF+catalog.MO_TABLES_REL_NAME_IDX].GetStringAt(int(entry.Offset)))
	}
	require.ElementsMatch(t, []string{catalog.MO_DATABASE, catalog.MO_TABLES, catalog.MO_COLUMNS, catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME}, names)
	for _, name := range names {
		table := e.catalog.Load().GetTableByName(0, catalog.MO_CATALOG_ID, name)
		require.NotNil(t, table)
		require.Equal(t, name, table.Name)
	}
}
