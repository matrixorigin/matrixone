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

package frontend

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	sm "github.com/lni/dragonboat/v4/statemachine"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	querypb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	queryclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

type fakeSession struct {
	id     string
	tenant string
}

func (s *fakeSession) GetUUIDString() string                       { return s.id }
func (s *fakeSession) GetTenantName() string                       { return s.tenant }
func (s *fakeSession) StatusSession() *status.Session              { return nil }
func (s *fakeSession) SetSessionRoutineStatus(status string) error { return nil }

// stubExecutor implements executor.SQLExecutor
type stubExecutor struct {
	query func() executor.Result
	drops []string
}

func (e *stubExecutor) Exec(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
	if strings.HasPrefix(strings.ToLower(sql), "select") {
		return e.query(), nil
	}
	e.drops = append(e.drops, sql)
	return executor.Result{}, nil
}

func (e *stubExecutor) ExecTxn(ctx context.Context, execFunc func(txn executor.TxnExecutor) error, opts executor.Options) error {
	return execFunc(&stubTxnExec{exec: e})
}

type stubTxnExec struct{ exec *stubExecutor }

func (t *stubTxnExec) Use(db string)                {}
func (t *stubTxnExec) LockTable(table string) error { return nil }
func (t *stubTxnExec) Exec(sql string, option executor.StatementOption) (executor.Result, error) {
	return t.exec.Exec(context.Background(), sql, executor.Options{})
}
func (t *stubTxnExec) Txn() client.TxnOperator { return nil }

// buildResult constructs executor.Result with two varchar columns.
func buildResult(dbs, names []string) executor.Result {
	mp := mpool.MustNewZeroNoFixed()
	vecDB := vector.NewVec(types.T_varchar.ToType(), mp)
	vecName := vector.NewVec(types.T_varchar.ToType(), mp)
	for _, v := range dbs {
		_ = vector.AppendBytes(vecDB, []byte(v), false, mp)
	}
	for _, v := range names {
		_ = vector.AppendBytes(vecName, []byte(v), false, mp)
	}
	bat := batch.NewWithSize(2)
	bat.SetRowCount(len(dbs))
	bat.Vecs[0] = vecDB
	bat.Vecs[1] = vecName
	return executor.Result{
		Batches: []*batch.Batch{bat},
		Mp:      mp,
	}
}

type tempGCKeeper struct {
	logservice.CNHAKeeperClient
	state   func(context.Context) (logpb.CheckerState, error)
	details func(context.Context) (logpb.ClusterDetails, error)
}

func (k tempGCKeeper) GetClusterState(ctx context.Context) (logpb.CheckerState, error) {
	return k.state(ctx)
}

func (k tempGCKeeper) GetClusterDetails(ctx context.Context) (logpb.ClusterDetails, error) {
	return k.details(ctx)
}

type tempGCQueryClient struct {
	queryclient.QueryClient
	send    func(context.Context, string, *querypb.Request) (*querypb.Response, error)
	release func(*querypb.Response)
}

func (q tempGCQueryClient) NewRequest(method querypb.CmdMethod) *querypb.Request {
	return &querypb.Request{CmdMethod: method}
}

func (q tempGCQueryClient) SendMessage(ctx context.Context, addr string, req *querypb.Request) (*querypb.Response, error) {
	return q.send(ctx, addr, req)
}

func (q tempGCQueryClient) Release(resp *querypb.Response) {
	q.release(resp)
}

func newTempGCRoutineManager(t *testing.T, service string, exec executor.SQLExecutor) *RoutineManager {
	t.Helper()
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, nil)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
	moruntime.SetupServiceBasedRuntime(service, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(service, rt) })
	ctrl := gomock.NewController(t)
	return &RoutineManager{
		ctx:            t.Context(),
		service:        service,
		sessionManager: queryservice.NewSessionManager(),
		pu: &config.ParameterUnit{
			StorageEngine: mock_frontend.NewMockEngine(ctrl),
			TxnClient:     mock_frontend.NewMockTxnClient(ctrl),
		},
	}
}

func tempGCInventory(ids ...string) (logpb.CheckerState, logpb.ClusterDetails) {
	state := logpb.CheckerState{CNState: logpb.CNState{Stores: make(map[string]logpb.CNStoreInfo)}}
	details := logpb.ClusterDetails{}
	for _, id := range ids {
		state.CNState.Stores[id] = logpb.CNStoreInfo{QueryAddress: id + "-query"}
		details.CNStores = append(details.CNStores, logpb.CNStore{UUID: id, QueryAddress: id + "-query"})
	}
	return state, details
}

func TestCleanOrphanTempTables(t *testing.T) {
	for _, multiCN := range []bool{false, true} {
		mode := "single CN"
		if multiCN {
			mode = "multi CN"
		}
		t.Run(mode, func(t *testing.T) {
			const local, peer = "cn-gc-local", "cn-gc-peer"
			localOwner, peerOwner, orphan := uuid.New(), uuid.New(), uuid.New()
			plain := defines.GenTempTableName(orphan, "db", "plain")
			quoted := defines.GenTempTableName(orphan, "db`name", "quoted`name")
			dbs := []string{"db", "db", "db`name", "", "db"}
			names := []string{defines.GenTempTableName(localOwner, "db", "live"), plain, quoted, plain, "permanent"}
			ids := []string{local}
			if multiCN {
				ids = append(ids, peer)
				dbs = append(dbs, "db", "db")
				names = append(names,
					defines.GenTempTableName(peerOwner, "db", "live"),
					defines.GenTempTableName(peerOwner, "db", "index"))
			}
			var steps []string
			exec := &stubExecutor{}
			rm := newTempGCRoutineManager(t, local, exec)
			exec.query = func() executor.Result {
				steps = append(steps, "candidates")
				// A session published during candidate discovery must be observed.
				rm.sessionManager.AddSession(&fakeSession{id: localOwner.String(), tenant: "sys"})
				return buildResult(dbs, names)
			}
			state, details := tempGCInventory(ids...)
			if multiCN {
				info := state.CNState.Stores[peer]
				info.WorkState = metadata.WorkState_Draining
				state.CNState.Stores[peer] = info
				// Admission can hide a CN from ClusterDetails. It still has to
				// supply a session inventory from the full registration set.
				details.ViewMetadataAdmission = &logpb.ViewMetadataAdmission{}
				details.CNStores = details.CNStores[:1]
			}
			rm.pu.HAKeeperClient = tempGCKeeper{
				state: func(context.Context) (logpb.CheckerState, error) {
					steps = append(steps, "registrations")
					return state, nil
				},
				details: func(context.Context) (logpb.ClusterDetails, error) {
					steps = append(steps, "details")
					return details, nil
				},
			}
			rm.pu.QueryClient = tempGCQueryClient{
				send: func(_ context.Context, addr string, req *querypb.Request) (*querypb.Response, error) {
					require.Empty(t, exec.drops)
					require.Equal(t, peer+"-query", addr)
					require.Equal(t, querypb.CmdMethod_ShowProcessList, req.CmdMethod)
					require.True(t, req.ShowProcessListRequest.SysTenant)
					steps = append(steps, "peer")
					return &querypb.Response{
						CmdMethod: querypb.CmdMethod_ShowProcessList,
						ShowProcessListResponse: &querypb.ShowProcessListResponse{
							Sessions: []*status.Session{{NodeID: peer, SessionID: peerOwner.String()}},
						},
					}, nil
				},
				release: func(*querypb.Response) {
					require.Empty(t, exec.drops)
					steps = append(steps, "release")
				},
			}

			require.NoError(t, rm.cleanOrphanTempTables())
			wantSteps := []string{"candidates", "registrations", "details"}
			if multiCN {
				wantSteps = append(wantSteps, "peer", "release")
			}
			require.Equal(t, wantSteps, steps)
			require.Len(t, exec.drops, 2)
			for i, want := range [][2]string{{"db", plain}, {"db`name", quoted}} {
				stmts, err := parsers.Parse(t.Context(), dialect.MYSQL, exec.drops[i], 0)
				require.NoError(t, err, exec.drops[i])
				require.Len(t, stmts, 1)
				drop := stmts[0].(*tree.DropTable)
				defer drop.Free()
				require.True(t, drop.IfExists)
				require.Len(t, drop.Names, 1)
				require.Equal(t, want[0], string(drop.Names[0].SchemaName))
				require.Equal(t, want[1], string(drop.Names[0].ObjectName))
			}
		})
	}
}

func TestCleanOrphanTempTablesRequiresCompleteOwners(t *testing.T) {
	const local, peer = "cn-gc-local", "cn-gc-peer"
	const retired = "cn-retired"
	const peerGeneration = 2
	const incomplete = "lacks complete SQL session evidence"
	deletion := func(id string, generation uint64, state logpb.CNSQLSessionState) logpb.DeletedStore {
		return logpb.DeletedStore{UUID: id, StoreType: "CN",
			CNDeletionSessionEvidence: &logpb.CNDeletionSessionEvidence{Generation: generation, State: state}}
	}
	drained := deletion(retired, 1, logpb.CNSQLSessionDrained)
	unknown := deletion(retired, 1, logpb.CNSQLSessionUnknown)
	tracked := deletion(retired, 1, logpb.CNSQLSessionTracked)
	transportErr := errors.New("query transport failed")
	empty := func() *querypb.Response {
		return &querypb.Response{
			CmdMethod:               querypb.CmdMethod_ShowProcessList,
			ShowProcessListResponse: &querypb.ShowProcessListResponse{},
		}
	}
	for _, test := range []struct {
		name         string
		topology     func(*logpb.CheckerState, *logpb.ClusterDetails)
		deleted      []logpb.DeletedStore
		peerResponse func(context.CancelFunc) (*querypb.Response, error)
		wantError    string
		wantCause    error
		wantCalls    int
		wantReleases int
		ownerOnPeer  bool
	}{
		{name: "valid empty inventories", wantCalls: 2, wantReleases: 2},
		{name: "last peer failed", wantError: "read sessions on CN", wantCause: transportErr, wantCalls: 2, wantReleases: 1,
			peerResponse: func(context.CancelFunc) (*querypb.Response, error) { return nil, transportErr }},
		{name: "last peer missing payload", wantError: "incomplete session inventory", wantCalls: 2, wantReleases: 2,
			peerResponse: func(context.CancelFunc) (*querypb.Response, error) {
				return &querypb.Response{CmdMethod: querypb.CmdMethod_ShowProcessList}, nil
			}},
		{name: "last peer missing session ID", wantError: "invalid session ID", wantCalls: 2, wantReleases: 2,
			peerResponse: func(context.CancelFunc) (*querypb.Response, error) {
				resp := empty()
				resp.ShowProcessListResponse.Sessions = []*status.Session{{}}
				return resp, nil
			}},
		{name: "canceled after last reply", wantError: context.Canceled.Error(), wantCause: context.Canceled, wantCalls: 2, wantReleases: 2,
			peerResponse: func(cancel context.CancelFunc) (*querypb.Response, error) {
				cancel()
				return empty(), nil
			}},
		{name: "missing address", wantError: "incomplete registration",
			topology: func(state *logpb.CheckerState, _ *logpb.ClusterDetails) {
				state.CNState.Stores[peer] = logpb.CNStoreInfo{}
			}},
		{name: "omitted member", wantError: "missing from cluster details",
			topology: func(_ *logpb.CheckerState, details *logpb.ClusterDetails) {
				details.CNStores = details.CNStores[:1]
			}},
		{name: "legacy owner still deleted", wantError: incomplete,
			deleted: []logpb.DeletedStore{{UUID: "cn-deleted", StoreType: "CN"}}},
		{name: "drained missing CN", wantCalls: 2, wantReleases: 2,
			deleted: []logpb.DeletedStore{drained}},
		{name: "drained CN is now a live owner", ownerOnPeer: true, wantCalls: 2, wantReleases: 2,
			deleted: []logpb.DeletedStore{deletion(peer, peerGeneration, logpb.CNSQLSessionDrained)}},
		{name: "drained tombstone does not replace failed live RPC", wantError: "read sessions on CN", wantCause: transportErr, wantCalls: 2, wantReleases: 1,
			deleted:      []logpb.DeletedStore{deletion(peer, 1, logpb.CNSQLSessionDrained)},
			peerResponse: func(context.CancelFunc) (*querypb.Response, error) { return nil, transportErr }},
		{name: "unknown deletion precedes drained", wantError: incomplete,
			deleted: []logpb.DeletedStore{unknown, drained}},
		{name: "unknown deletion follows drained", wantError: incomplete,
			deleted: []logpb.DeletedStore{drained, unknown}},
		{name: "drained cannot cover unresolved predecessors", wantError: incomplete,
			deleted: []logpb.DeletedStore{deletion(retired, 1, logpb.CNSQLSessionUnresolved), drained}},
		{name: "drained cannot cover zero generation", wantError: incomplete,
			deleted: []logpb.DeletedStore{deletion(retired, 0, logpb.CNSQLSessionTracked), drained}},
		{name: "drained cannot cover another CN", wantError: incomplete,
			deleted: []logpb.DeletedStore{tracked, deletion("cn-other-retired", 1, logpb.CNSQLSessionDrained)}},
		{name: "drained cannot cover legacy deletion", wantError: incomplete,
			deleted: []logpb.DeletedStore{{UUID: retired, StoreType: "CN"}, drained}},
		{name: "new registration cannot cover legacy deletion", wantError: incomplete,
			deleted: []logpb.DeletedStore{{UUID: peer, StoreType: "CN"}}},
		{name: "tracked generation missing", wantError: incomplete,
			deleted: []logpb.DeletedStore{tracked}},
		{name: "new registration cannot cover deleted generation", wantError: incomplete,
			deleted: []logpb.DeletedStore{deletion(peer, 1, logpb.CNSQLSessionTracked)}},
		{name: "same generation can report live owner", ownerOnPeer: true, wantCalls: 2, wantReleases: 2,
			deleted: []logpb.DeletedStore{deletion(peer, peerGeneration, logpb.CNSQLSessionTracked)}},
		{name: "same generation can report ended owner", wantCalls: 2, wantReleases: 2,
			deleted: []logpb.DeletedStore{deletion(peer, peerGeneration, logpb.CNSQLSessionTracked)}},
		{name: "same generation cannot cover unresolved predecessors", wantError: incomplete,
			deleted: []logpb.DeletedStore{deletion(peer, peerGeneration, logpb.CNSQLSessionUnresolved)}},
		{name: "future state cannot cover deletion", wantError: incomplete,
			deleted: []logpb.DeletedStore{deletion(peer, peerGeneration, logpb.CNSQLSessionState(100))}},
		{name: "drained claim without generation", wantError: incomplete,
			deleted: []logpb.DeletedStore{deletion(retired, 0, logpb.CNSQLSessionDrained)}},
		{name: "drained claim without UUID", wantError: incomplete,
			deleted: []logpb.DeletedStore{deletion("", 1, logpb.CNSQLSessionDrained)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			owner := uuid.New()
			physical := defines.GenTempTableName(owner, "db", "candidate")
			exec := &stubExecutor{query: func() executor.Result {
				return buildResult([]string{"db"}, []string{physical})
			}}
			rm := newTempGCRoutineManager(t, local, exec)
			rm.ctx = ctx
			state, details := tempGCInventory(local, peer, "cn-gc-third")
			peerStore := state.CNState.Stores[peer]
			peerStore.ViewMetadataAdmissionGeneration = peerGeneration
			state.CNState.Stores[peer] = peerStore
			details.CNStores[1].ViewMetadataAdmissionGeneration = peerGeneration
			details.DeletedStores = test.deleted
			if test.topology != nil {
				test.topology(&state, &details)
			}
			rm.pu.HAKeeperClient = tempGCKeeper{
				state:   func(context.Context) (logpb.CheckerState, error) { return state, nil },
				details: func(context.Context) (logpb.ClusterDetails, error) { return details, nil },
			}
			var calls, releases int
			rm.pu.QueryClient = tempGCQueryClient{
				send: func(_ context.Context, addr string, _ *querypb.Request) (*querypb.Response, error) {
					require.Empty(t, exec.drops)
					require.Equal(t, calls, releases, "release the previous reply before calling another peer")
					calls++
					if calls == 2 && test.peerResponse != nil {
						return test.peerResponse(cancel)
					}
					resp := empty()
					if test.ownerOnPeer && addr == peer+"-query" {
						resp.ShowProcessListResponse.Sessions = []*status.Session{{NodeID: peer, SessionID: owner.String()}}
					}
					return resp, nil
				},
				release: func(*querypb.Response) { releases++ },
			}
			err := rm.cleanOrphanTempTables()
			if test.wantError != "" {
				require.ErrorContains(t, err, test.wantError)
				if test.wantCause != nil {
					require.ErrorIs(t, err, test.wantCause)
					require.ErrorContains(t, err, test.wantCause.Error())
				} else {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState), "%v", err)
				}
				require.Empty(t, exec.drops)
			} else {
				require.NoError(t, err)
				if test.ownerOnPeer {
					require.Empty(t, exec.drops)
				} else {
					require.Len(t, exec.drops, 1)
				}
			}
			require.Equal(t, test.wantCalls, calls)
			require.Equal(t, test.wantReleases, releases)
		})
	}
}

func TestCleanOrphanTempTablesAfterStoppedUpgrade(t *testing.T) {
	// Raw HAKeeperRSMState snapshot serialized with v4.2.9's checked-in
	// MarshalToSizedBuffer (6c05e42f9f660a207077b050b8ec285ccf3f8103).
	// It contains two live registrations and two legacy deletion records.
	const snapshotHex = "080110013004526c0a360a12636e2d757067726164652d726574697265641220" +
		"08015218636e2d757067726164652d726574697265642d717565727972007801" +
		"0a320a10636e2d757067726164652d6c6f63616c121e08015216636e2d757067726164652d6c6f63616c2d717565727972007801" +
		"5a0062006a0072007a008201240a1a636e2d757067726164652d686973746f72792d657870697265641202434e20012802" +
		"8201280a17636e2d757067726164652d686973746f72792d6b6570741202434e2001288080e0d3c8949d01920100"
	const local, retired = "cn-upgrade-local", "cn-upgrade-retired"
	snapshot, err := hex.DecodeString(snapshotHex)
	require.NoError(t, err)
	rsm := hakeeper.NewStateMachine(0, 1)
	t.Cleanup(func() { assert.NoError(t, rsm.Close()) })
	require.NoError(t, rsm.RecoverFromSnapshot(bytes.NewReader(snapshot), nil, nil))
	var raftIndex uint64 = 1
	apply := func(cmd []byte) {
		raftIndex++
		_, err := rsm.Update(sm.Entry{Index: raftIndex, Cmd: cmd})
		require.NoError(t, err)
	}
	hb := logpb.CNStoreHeartbeat{
		UUID: local, QueryAddress: local + "-query", ViewMetadataAdmissionSupported: true,
		ViewMetadataAdmissionGeneration: 1, ViewMetadataIngressReady: true,
	}
	data, err := hb.Marshal()
	require.NoError(t, err)
	// Exercise both new registration and normal expiry of a stopped CN.
	apply(hakeeper.GetCNStoreHeartbeatCmd(data))
	apply(hakeeper.GetDeleteCNStoreCmd(logpb.DeleteCNStore{
		StoreID: retired, DownTime: int64(8*24*time.Hour + time.Second),
	}))

	liveOwner, orphan := uuid.New(), uuid.New()
	exec := &stubExecutor{query: func() executor.Result {
		return buildResult([]string{"db", "db"}, []string{
			defines.GenTempTableName(liveOwner, "db", "live"),
			defines.GenTempTableName(orphan, "db", "orphan"),
		})
	}}
	rm := newTempGCRoutineManager(t, local, exec)
	rm.sessionManager.AddSession(&fakeSession{id: liveOwner.String(), tenant: "sys"})
	rm.pu.HAKeeperClient = tempGCKeeper{
		state: func(context.Context) (logpb.CheckerState, error) {
			state, err := rsm.Lookup(&hakeeper.StateQuery{})
			require.NoError(t, err)
			return *state.(*logpb.CheckerState), nil
		},
		details: func(context.Context) (logpb.ClusterDetails, error) {
			details, err := rsm.Lookup(&hakeeper.ClusterDetailsQuery{})
			require.NoError(t, err)
			return *details.(*logpb.ClusterDetails), nil
		},
	}
	require.ErrorContains(t, rm.cleanOrphanTempTables(), "departed CN sessions are unresolved")
	require.Empty(t, exec.drops)
	apply(hakeeper.GetConfirmStoppedLegacyCNSessionsCmd())
	require.NoError(t, rm.cleanOrphanTempTables())
	require.Equal(t, []string{"drop table if exists `db`.`" + defines.GenTempTableName(orphan, "db", "orphan") + "`"}, exec.drops)
}

func TestCleanOrphanTempTablesAfterSameGenerationRetirement(t *testing.T) {
	const local, retired = "cn-gc-local", "cn-retired"
	tracked := logpb.CNDeletionSessionEvidence{Generation: 1, State: logpb.CNSQLSessionTracked}
	drained := logpb.CNDeletionSessionEvidence{Generation: 1, State: logpb.CNSQLSessionDrained}
	drainedNext := logpb.CNDeletionSessionEvidence{Generation: 2, State: logpb.CNSQLSessionDrained}
	for _, test := range []struct {
		name        string
		deletions   []logpb.CNDeletionSessionEvidence
		expireAfter int
		replacement bool
		drainFirst  bool
		wantDrop    bool
	}{
		{name: "normal retirement", deletions: []logpb.CNDeletionSessionEvidence{drained}, wantDrop: true},
		{name: "same generation drains after returning", deletions: []logpb.CNDeletionSessionEvidence{tracked, drained}, wantDrop: true},
		{name: "later tracked deletion revokes drain", deletions: []logpb.CNDeletionSessionEvidence{drained, tracked}},
		{name: "different generation cannot cover earlier deletion", deletions: []logpb.CNDeletionSessionEvidence{tracked, drainedNext}},
		{name: "unresolved deletion outlives history", deletions: []logpb.CNDeletionSessionEvidence{tracked}, expireAfter: 1},
		{name: "drained deletion can expire", deletions: []logpb.CNDeletionSessionEvidence{drained}, expireAfter: 1, wantDrop: true},
		{name: "same generation drains after history expiry", deletions: []logpb.CNDeletionSessionEvidence{tracked, drained}, expireAfter: 1, wantDrop: true},
		{name: "different generation drains after history expiry", deletions: []logpb.CNDeletionSessionEvidence{tracked, drainedNext}, expireAfter: 1},
		{name: "replacement cannot cover live predecessor", replacement: true},
		{name: "replacement after predecessor drains", replacement: true, drainFirst: true, wantDrop: true},
		{name: "replacement preserves drain after same generation returns", deletions: []logpb.CNDeletionSessionEvidence{tracked},
			replacement: true, drainFirst: true, wantDrop: true},
		{name: "replacement preserves drain after history expiry", deletions: []logpb.CNDeletionSessionEvidence{tracked},
			expireAfter: 1, replacement: true, drainFirst: true, wantDrop: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			rsm := hakeeper.NewStateMachine(0, 1)
			t.Cleanup(func() { assert.NoError(t, rsm.Close()) })
			var index uint64
			apply := func(cmd []byte) {
				index++
				_, err := rsm.Update(sm.Entry{Index: index, Cmd: cmd})
				require.NoError(t, err)
			}
			heartbeat := func(id string, generation uint64, drained bool) {
				hb := logpb.CNStoreHeartbeat{
					UUID: id, QueryAddress: id + "-query", ViewMetadataAdmissionSupported: true,
					ViewMetadataAdmissionGeneration: generation, ViewMetadataIngressReady: !drained,
					SQLSessionsDrained: drained,
				}
				data, err := hb.Marshal()
				require.NoError(t, err)
				apply(hakeeper.GetCNStoreHeartbeatCmd(data))
			}
			heartbeat(local, 3, false)
			// Deletion is a checker transition. A heartbeat after it can recreate
			// the registration of the same still-running generation.
			deletedAt := time.Hour
			for i, deletion := range test.deletions {
				heartbeat(retired, deletion.Generation, false)
				if deletion.State == logpb.CNSQLSessionDrained {
					heartbeat(retired, deletion.Generation, true)
				}
				apply(hakeeper.GetDeleteCNStoreCmd(logpb.DeleteCNStore{
					StoreID: retired, DownTime: int64(deletedAt),
				}))
				if i+1 == test.expireAfter {
					deletedAt += 8 * 24 * time.Hour
					apply(hakeeper.GetDeleteCNStoreCmd(logpb.DeleteCNStore{
						StoreID: "absent-cn", DownTime: int64(deletedAt),
					}))
				}
				deletedAt += time.Hour
			}
			if test.replacement {
				heartbeat(retired, 1, false)
				if test.drainFirst {
					heartbeat(retired, 1, true)
				}
				heartbeat(retired, 2, false)
			}

			state, err := rsm.Lookup(&hakeeper.StateQuery{})
			require.NoError(t, err)
			stores := state.(*logpb.CheckerState).CNState.Stores
			if test.replacement {
				require.Equal(t, uint64(2), stores[retired].ViewMetadataAdmissionGeneration)
			} else {
				require.NotContains(t, stores, retired)
			}
			details, err := rsm.Lookup(&hakeeper.ClusterDetailsQuery{})
			require.NoError(t, err)
			deletions := details.(*logpb.ClusterDetails).DeletedStores
			wantDeletions := test.deletions[test.expireAfter:]
			require.Len(t, deletions, len(wantDeletions))
			for i, deletion := range deletions {
				require.Equal(t, retired, deletion.UUID)
				expected := wantDeletions[i]
				if test.replacement && test.drainFirst {
					expected = drained
				}
				assert.Equal(t, &expected, deletion.CNDeletionSessionEvidence)
			}

			physical := defines.GenTempTableName(uuid.New(), "db", "candidate")
			exec := &stubExecutor{query: func() executor.Result {
				return buildResult([]string{"db"}, []string{physical})
			}}
			rm := newTempGCRoutineManager(t, local, exec)
			rm.pu.HAKeeperClient = tempGCKeeper{
				state: func(context.Context) (logpb.CheckerState, error) { return *state.(*logpb.CheckerState), nil },
				details: func(context.Context) (logpb.ClusterDetails, error) {
					return *details.(*logpb.ClusterDetails), nil
				},
			}
			rm.pu.QueryClient = tempGCQueryClient{
				send: func(_ context.Context, addr string, _ *querypb.Request) (*querypb.Response, error) {
					require.Equal(t, retired+"-query", addr)
					return &querypb.Response{
						CmdMethod:               querypb.CmdMethod_ShowProcessList,
						ShowProcessListResponse: &querypb.ShowProcessListResponse{},
					}, nil
				},
				release: func(*querypb.Response) {},
			}
			err = rm.cleanOrphanTempTables()
			if test.wantDrop {
				assert.NoError(t, err)
				assert.Equal(t, []string{"drop table if exists `db`.`" + physical + "`"}, exec.drops)
			} else {
				assert.Error(t, err)
				assert.Empty(t, exec.drops)
			}
		})
	}
}

// TestStartTempTableGC_Lifecycle verifies the GC loop runs and can be stopped.
func TestStartTempTableGC_Lifecycle(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	rt := moruntime.NewRuntime(metadata.ServiceType_CN, "cn-ut-gc", nil, moruntime.WithClock(clock.NewHLCClock(func() int64 { return time.Now().UnixNano() }, time.Duration(0))))
	moruntime.SetupServiceBasedRuntime("cn-ut-gc", rt)

	// We only care that cleanOrphanTempTables is called.
	// We mock ExecWithResult to signal via a channel.
	called := make(chan struct{}, 1)
	origExecWithResult := iscp.ExecWithResult
	iscp.ExecWithResult = func(ctx context.Context, sql, cnUUID string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		select {
		case called <- struct{}{}:
		default:
		}
		// return empty result to avoid further processing/errors in cleanOrphanTempTables
		return buildResult(nil, nil), nil
	}
	defer func() { iscp.ExecWithResult = origExecWithResult }()

	// Setup minimal server
	ctx, cancel := context.WithCancel(context.Background())
	rm := &RoutineManager{
		ctx:            ctx,
		sessionManager: queryservice.NewSessionManager(),
	}
	// Inject a valid executor for the check inside cleanOrphanTempTables
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, &stubExecutor{})

	rm.service = "cn-ut-gc"
	rm.pu = &config.ParameterUnit{
		StorageEngine: mock_frontend.NewMockEngine(ctrl),
		TxnClient:     mock_frontend.NewMockTxnClient(ctrl),
	}
	mo := &MOServer{rm: rm}

	// Start GC with short interval
	mo.startTempTableGC(time.Millisecond * 10)
	defer func() {
		cancel()
		mo.wg.Wait()
	}()

	// valid it runs
	select {
	case <-called:
		// success
	case <-time.After(time.Second):
		t.Fatal("GC loop did not run within timeout")
	}

}

// TestStartTempTableGC_PanicRecovery verifies the GC loop recovers from panics.
func TestStartTempTableGC_PanicRecovery(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	rt := moruntime.NewRuntime(metadata.ServiceType_CN, "cn-ut-panic", nil, moruntime.WithClock(clock.NewHLCClock(func() int64 { return time.Now().UnixNano() }, time.Duration(0))))
	moruntime.SetupServiceBasedRuntime("cn-ut-panic", rt)

	var callCount atomic.Int32
	recovered := make(chan struct{}, 1)

	origExecWithResult := iscp.ExecWithResult
	iscp.ExecWithResult = func(ctx context.Context, sql, cnUUID string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		n := callCount.Add(1)
		if n == 1 {
			panic("simulated panic in GC")
		}
		// Subsequent calls success
		select {
		case recovered <- struct{}{}:
		default:
		}
		return buildResult(nil, nil), nil
	}
	defer func() { iscp.ExecWithResult = origExecWithResult }()

	ctx, cancel := context.WithCancel(context.Background())
	rm := &RoutineManager{
		ctx:            ctx,
		sessionManager: queryservice.NewSessionManager(),
	}
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, &stubExecutor{})

	rm.service = "cn-ut-panic"
	rm.pu = &config.ParameterUnit{
		StorageEngine: mock_frontend.NewMockEngine(ctrl),
		TxnClient:     mock_frontend.NewMockTxnClient(ctrl),
	}
	mo := &MOServer{rm: rm}

	// Start GC
	mo.startTempTableGC(time.Millisecond * 10)
	defer func() {
		cancel()
		mo.wg.Wait()
	}()

	// Wait for recovery (second call)
	select {
	case <-recovered:
		// success
	case <-time.After(time.Second):
		t.Fatal("GC loop did not recover from panic within timeout")
	}

}
