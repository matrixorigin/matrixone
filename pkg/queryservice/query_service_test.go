// Copyright 2021 - 2023 Matrix Origin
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

package queryservice

import (
	"context"
	"fmt"
	"math"
	"os"
	goruntime "runtime"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	pb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
)

func testCreateQueryService(t *testing.T) QueryService {
	sid := ""
	runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
	cluster := clusterservice.NewMOCluster(
		sid,
		nil,
		0,
		clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{{}}, nil))
	runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.ClusterService, cluster)
	defer cluster.Close()
	address := fmt.Sprintf("unix:///tmp/%d.sock", time.Now().Nanosecond())
	err := os.RemoveAll(address[7:])
	assert.NoError(t, err)
	qs, err := NewQueryService("", address, morpc.Config{})
	assert.NoError(t, err)
	return qs
}

func TestNewQueryService(t *testing.T) {
	qs := testCreateQueryService(t)
	assert.NotNil(t, qs)
}

func TestQueryService(t *testing.T) {
	cn := metadata.CNService{
		ServiceID: "s1",
	}

	t.Run("sys tenant", func(t *testing.T) {
		runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			req := cli.NewRequest(pb.CmdMethod_ShowProcessList)
			req.ShowProcessListRequest = &pb.ShowProcessListRequest{
				Tenant:    "sys",
				SysTenant: true,
			}
			resp, err := cli.SendMessage(ctx, addr, req)
			assert.NoError(t, err)
			defer cli.Release(resp)
			assert.NotNil(t, resp.ShowProcessListResponse)
			assert.Equal(t, 3, len(resp.ShowProcessListResponse.Sessions))
		})
	})

	t.Run("common tenant", func(t *testing.T) {
		runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			req := cli.NewRequest(pb.CmdMethod_ShowProcessList)
			req.ShowProcessListRequest = &pb.ShowProcessListRequest{
				Tenant:    "t1",
				SysTenant: false,
			}
			resp, err := cli.SendMessage(ctx, addr, req)
			assert.NoError(t, err)
			defer cli.Release(resp)
			assert.NotNil(t, resp.ShowProcessListResponse)
			assert.Equal(t, 1, len(resp.ShowProcessListResponse.Sessions))
		})
	})

	t.Run("bad request", func(t *testing.T) {
		runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			req := cli.NewRequest(pb.CmdMethod_ShowProcessList)
			_, err := cli.SendMessage(ctx, addr, req)
			assert.Error(t, err)
			assert.Equal(t, "internal error: bad request", err.Error())
		})
	})

	t.Run("unsupported cmd", func(t *testing.T) {
		runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			req := cli.NewRequest(pb.CmdMethod(math.MaxInt32))
			_, err := cli.SendMessage(ctx, addr, req)
			assert.Error(t, err)
			assert.Equal(t, "not supported: 2147483647 not support in current version", err.Error())
		})
	})
}

func TestQueryServiceKillConn(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
		defer cancel()
		req := cli.NewRequest(pb.CmdMethod_KillConn)
		req.KillConnRequest = &pb.KillConnRequest{
			AccountID: 10,
			Version:   10,
		}
		resp, err := cli.SendMessage(ctx, addr, req)
		assert.NoError(t, err)
		defer cli.Release(resp)
		assert.NotNil(t, resp.KillConnResponse)
		assert.Equal(t, true, resp.KillConnResponse.Success)
		// Cancel context before cleanup to help cleanup goroutines exit faster
		// This reduces the chance of timeout during client.Close()
		cancel()
	})
}

func TestQueryServiceGOMaxProcs(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
		defer cancel()
		req := cli.NewRequest(pb.CmdMethod_GOMAXPROCS)
		req.GoMaxProcsRequest.MaxProcs = 0
		resp, err := cli.SendMessage(ctx, addr, req)
		assert.NoError(t, err)
		defer cli.Release(resp)
		assert.NotNil(t, resp.GoMaxProcsResponse)
		assert.Equal(t, int32(goruntime.NumCPU()), resp.GoMaxProcsResponse.MaxProcs)
	})
}

func runTestWithQueryService(t *testing.T, cn metadata.CNService, fs fileservice.FileService, fn func(cli client.QueryClient, addr string)) {
	sid := ""
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			defer leaktest.AfterTest(t)()
			runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			runtime.SetupServiceBasedRuntime(cn.ServiceID, runtime.ServiceRuntime(sid))
			address := fmt.Sprintf("unix:///tmp/cn-%d-%s.sock",
				time.Now().Nanosecond(), cn.ServiceID)

			if err := os.RemoveAll(address[7:]); err != nil {
				panic(err)
			}
			cluster := clusterservice.NewMOCluster(
				sid,
				nil,
				0,
				clusterservice.WithDisableRefresh(),
				clusterservice.WithServices([]metadata.CNService{{
					ServiceID:    cn.ServiceID,
					QueryAddress: address,
				}}, nil))
			defer cluster.Close()
			runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.ClusterService, cluster)

			sm := NewSessionManager()
			sm.AddSession(&mockSession{id: "s1", tenant: "t1"})
			sm.AddSession(&mockSession{id: "s2", tenant: "t2"})
			sm.AddSession(&mockSession{id: "s3", tenant: "t3"})

			qs, err := NewQueryService(cn.ServiceID, address, morpc.Config{})
			assert.NoError(t, err)

			// Use adaptive retry policy and circuit breaker for tests
			// Fast retries initially for normal case, but circuit breaker
			// will open after 3 failures to prevent wasting time on dead nodes
			cfg := morpc.Config{}
			cfg.ClientOptions = []morpc.ClientOption{
				morpc.WithClientRetryPolicy(morpc.RetryPolicy{
					MaxRetries:     10,
					InitialBackoff: 10 * time.Millisecond,
					MaxBackoff:     1 * time.Second,
					Multiplier:     2.0,
					JitterFraction: 0.0,
				}),
				morpc.WithClientCircuitBreaker(morpc.CircuitBreakerConfig{
					Enabled:             true,
					FailureThreshold:    3,
					ResetTimeout:        5 * time.Second,
					HalfOpenMaxRequests: 1,
				}),
			}
			qt, err := client.NewQueryClient(cn.ServiceID, cfg)
			assert.NoError(t, err)

			qs.AddHandleFunc(pb.CmdMethod_ShowProcessList, func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
				if req.ShowProcessListRequest == nil {
					return moerr.NewInternalError(ctx, "bad request")
				}
				var ss []Session
				if req.ShowProcessListRequest.SysTenant {
					ss = sm.GetAllSessions()
				} else {
					ss = sm.GetSessionsByTenant(req.ShowProcessListRequest.Tenant)
				}
				sessions := make([]*status.Session, 0, len(ss))
				for _, ses := range ss {
					sessions = append(sessions, ses.StatusSession(req.ShowProcessListRequest.Format))
				}
				resp.ShowProcessListResponse = &pb.ShowProcessListResponse{
					Sessions: sessions,
				}
				return nil
			}, false)
			qs.AddHandleFunc(pb.CmdMethod_KillConn, func(ctx context.Context, request *pb.Request, response *pb.Response, _ *morpc.Buffer) error {
				response.KillConnResponse = &pb.KillConnResponse{Success: true}
				return nil
			}, false)
			qs.AddHandleFunc(pb.CmdMethod_AlterAccount, func(ctx context.Context, request *pb.Request, response *pb.Response, _ *morpc.Buffer) error {
				response.AlterAccountResponse = &pb.AlterAccountResponse{AlterSuccess: true}
				return nil
			}, false)
			qs.AddHandleFunc(pb.CmdMethod_TraceSpan, func(ctx context.Context, request *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
				resp.TraceSpanResponse = &pb.TraceSpanResponse{
					Resp: "echo",
				}
				return nil
			}, false)
			qs.AddHandleFunc(pb.CmdMethod_GetCacheInfo, func(ctx context.Context, request *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
				ci := &pb.CacheInfo{
					NodeType:  cn.ServiceID,
					NodeId:    "uuid",
					CacheType: "memory",
				}
				resp.GetCacheInfoResponse = &pb.GetCacheInfoResponse{
					CacheInfoList: []*pb.CacheInfo{ci},
				}
				return nil
			}, false)
			qs.AddHandleFunc(pb.CmdMethod_GetTxnInfo, func(ctx context.Context, request *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
				ti := &pb.TxnInfo{
					CreateAt:  time.Now(),
					Meta:      nil,
					UserTxn:   true,
					WaitLocks: nil,
				}
				resp.GetTxnInfoResponse = &pb.GetTxnInfoResponse{
					CnId:        "uuid",
					TxnInfoList: []*pb.TxnInfo{ti},
				}
				return nil
			}, false)
			qs.AddHandleFunc(pb.CmdMethod_GetLockInfo, func(ctx context.Context, request *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
				li := &pb.LockInfo{
					TableId:     100,
					Keys:        nil,
					LockMode:    lock.LockMode_Shared,
					IsRangeLock: true,
					Holders:     nil,
					Waiters:     nil,
				}
				resp.GetLockInfoResponse = &pb.GetLockInfoResponse{
					CnId:         "uuid1",
					LockInfoList: []*pb.LockInfo{li},
				}
				return nil
			}, false)

			qs.AddHandleFunc(pb.CmdMethod_GetCacheData,
				func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
					wr := &pb.WrappedResponse{
						Response: resp,
					}
					err := fileservice.HandleRemoteRead(ctx, fs, req, wr)
					if err != nil {
						return err
					}
					qs.SetReleaseFunc(resp, wr.ReleaseFunc)
					return nil
				},
				false,
			)

			qs.AddHandleFunc(pb.CmdMethod_GetStatsInfo,
				func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
					resp.GetStatsInfoResponse = &pb.GetStatsInfoResponse{
						StatsInfo: &statsinfo.StatsInfo{
							TableCnt: 100,
						},
					}
					return nil
				},
				false,
			)

			qs.AddHandleFunc(pb.CmdMethod_GOMAXPROCS,
				func(ctx context.Context, req *pb.Request, resp *pb.Response, _ *morpc.Buffer) error {
					resp.GoMaxProcsResponse.MaxProcs = int32(goruntime.NumCPU())
					return nil
				},
				false,
			)

			err = qs.Start()
			assert.NoError(t, err)

			fn(qt, address)

			err = qs.Close()
			assert.NoError(t, err)
			err = qt.Close()
			assert.NoError(t, err)
		},
	)
}

func TestQueryServiceAlterAccount(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
		defer cancel()
		req := cli.NewRequest(pb.CmdMethod_AlterAccount)
		req.AlterAccountRequest = &pb.AlterAccountRequest{
			TenantId: 10,
			Status:   "restricted",
		}
		resp, err := cli.SendMessage(ctx, addr, req)
		assert.NoError(t, err)
		defer cli.Release(resp)
		assert.NotNil(t, resp.AlterAccountResponse)
		assert.Equal(t, true, resp.AlterAccountResponse.AlterSuccess)
	})
}

func TestQueryServiceTraceSpan(t *testing.T) {
	cn := metadata.CNService{ServiceID: "s1"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
		defer cancel()
		req := cli.NewRequest(pb.CmdMethod_TraceSpan)
		req.TraceSpanRequest = &pb.TraceSpanRequest{
			Cmd:   "cmd",
			Spans: "spans",
		}
		resp, err := cli.SendMessage(ctx, addr, req)
		assert.NoError(t, err)
		defer cli.Release(resp)
		assert.NotNil(t, resp.TraceSpanResponse)
		assert.Equal(t, "echo", resp.TraceSpanResponse.Resp)
	})
}

func TestRequestMultipleCn(t *testing.T) {
	type args struct {
		ctx                   context.Context
		nodes                 []string
		qs                    QueryService
		genRequest            func() *pb.Request
		handleValidResponse   func(string, *pb.Response)
		handleInvalidResponse func(string, error)
	}

	cn := metadata.CNService{ServiceID: "test_request_multi_cn"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
		defer cancel()

		//////

		tests := []struct {
			name    string
			args    args
			wantErr assert.ErrorAssertionFunc
		}{
			{
				name: "genRequest is nil",
				args: args{
					ctx:                   context.Background(),
					nodes:                 []string{},
					qs:                    nil,
					genRequest:            nil,
					handleValidResponse:   nil,
					handleInvalidResponse: nil,
				},
				wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
					assert.NotNil(t, err)
					return true
				},
			},
			{
				name: "handleValidResponse is nil",
				args: args{
					ctx:                   context.Background(),
					nodes:                 []string{},
					qs:                    nil,
					genRequest:            func() *pb.Request { return nil },
					handleValidResponse:   nil,
					handleInvalidResponse: nil,
				},
				wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
					assert.NotNil(t, err)
					return true
				},
			},
			{
				name: "get cache info",
				args: args{
					ctx:   context.Background(),
					nodes: []string{},
					qs:    nil,
					genRequest: func() *pb.Request {
						req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
						req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
						return req
					},
					handleValidResponse: func(nodeAddr string, rsp *pb.Response) {
						if rsp != nil && rsp.GetCacheInfoResponse != nil {
							assert.GreaterOrEqual(t, len(rsp.GetCacheInfoResponse.GetCacheInfoList()), 1)
						}
					},
					handleInvalidResponse: nil,
				},
				wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
					assert.Nil(t, err)
					return true
				},
			},
			{
				name: "get txn info",
				args: args{
					ctx:   context.Background(),
					nodes: []string{},
					qs:    nil,
					genRequest: func() *pb.Request {
						req := cli.NewRequest(pb.CmdMethod_GetTxnInfo)
						req.GetTxnInfoRequest = &pb.GetTxnInfoRequest{}
						return req
					},
					handleValidResponse: func(nodeAddr string, rsp *pb.Response) {
						if rsp != nil && rsp.GetTxnInfoResponse != nil {
							fmt.Printf("%v\n", rsp.GetTxnInfoResponse.TxnInfoList[0].UserTxn)
							assert.Equal(t, rsp.GetTxnInfoResponse.GetCnId(), "uuid")
							assert.True(t, rsp.GetTxnInfoResponse.TxnInfoList[0].UserTxn)
							assert.GreaterOrEqual(t, len(rsp.GetTxnInfoResponse.TxnInfoList), 1)
						}
					},
					handleInvalidResponse: nil,
				},
				wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
					assert.Nil(t, err)
					return true
				},
			},
			{
				name: "get lock info",
				args: args{
					ctx:   context.Background(),
					nodes: []string{},
					qs:    nil,
					genRequest: func() *pb.Request {
						req := cli.NewRequest(pb.CmdMethod_GetLockInfo)
						req.GetLockInfoRequest = &pb.GetLockInfoRequest{}
						return req
					},
					handleValidResponse: func(nodeAddr string, rsp *pb.Response) {
						if rsp != nil && rsp.GetLockInfoResponse != nil {
							li := rsp.GetLockInfoResponse.LockInfoList[0]
							fmt.Printf("%v %v %v %v\n", rsp.GetLockInfoResponse.GetCnId(), li.TableId, li.LockMode, li.IsRangeLock)
							assert.Equal(t, rsp.GetLockInfoResponse.GetCnId(), "uuid1")
							assert.Equal(t, li.TableId, uint64(100))
							assert.Equal(t, li.LockMode, lock.LockMode_Shared)
							assert.True(t, li.IsRangeLock)
							assert.GreaterOrEqual(t, len(rsp.GetLockInfoResponse.LockInfoList), 1)
						}
					},
					handleInvalidResponse: nil,
				},
				wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
					assert.Nil(t, err)
					return true
				},
			},
		}

		//////

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				tt.wantErr(t,
					RequestMultipleCn(ctx,
						[]string{addr},
						cli,
						tt.args.genRequest,
						tt.args.handleValidResponse,
						tt.args.handleInvalidResponse),
					fmt.Sprintf("RequestMultipleCn(%v, %v, %v, %v, %v, %v)", tt.args.ctx, tt.args.nodes, tt.args.qs, tt.args.genRequest != nil, tt.args.handleValidResponse != nil, tt.args.handleInvalidResponse != nil))
			})
		}
	})

}

func TestRequestMultipleCn2(t *testing.T) {
	type args struct {
		ctx                   context.Context
		nodes                 []string
		qs                    QueryService
		genRequest            func() *pb.Request
		handleValidResponse   func(string, *pb.Response)
		handleInvalidResponse func(string, error)
	}

	cn := metadata.CNService{ServiceID: "test_request_multi_cn"}
	runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
		ctx, cancel := context.WithTimeout(context.Background(), 0)
		cancel()

		//////

		tests := []struct {
			name    string
			args    args
			wantErr assert.ErrorAssertionFunc
		}{
			{
				name: "context timeout",
				args: args{
					ctx:   context.Background(),
					nodes: []string{},
					qs:    nil,
					genRequest: func() *pb.Request {
						req := cli.NewRequest(pb.CmdMethod_GetCacheInfo)
						req.GetCacheInfoRequest = &pb.GetCacheInfoRequest{}
						return req
					},
					handleValidResponse: func(nodeAddr string, rsp *pb.Response) {
						if rsp != nil && rsp.GetCacheInfoResponse != nil {
							assert.GreaterOrEqual(t, len(rsp.GetCacheInfoResponse.GetCacheInfoList()), 1)
						}
					},
					handleInvalidResponse: nil,
				},
				wantErr: func(t assert.TestingT, err error, i ...interface{}) bool {
					return true
				},
			},
		}

		//////

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				tt.wantErr(t,
					RequestMultipleCn(ctx,
						[]string{addr},
						cli,
						tt.args.genRequest,
						tt.args.handleValidResponse,
						tt.args.handleInvalidResponse),
					fmt.Sprintf("RequestMultipleCn(%v, %v, %v, %v, %v, %v)", tt.args.ctx, tt.args.nodes, tt.args.qs, tt.args.genRequest != nil, tt.args.handleValidResponse != nil, tt.args.handleInvalidResponse != nil))
			})
		}
	})

}

func TestQueryService_RemoteCache(t *testing.T) {
	defer leaktest.AfterTest(t)()
	cn := metadata.CNService{
		ServiceID: "s1",
	}

	ctx := context.Background()
	memCap := toml.ByteSize(102400)
	fs, err := fileservice.NewLocalFS(ctx, "local", t.TempDir(), fileservice.CacheConfig{MemoryCapacity: &memCap}, nil)
	require.NoError(t, err)
	defer fs.Close(ctx)

	t.Run("main", func(t *testing.T) {
		runTestWithQueryService(t, cn, fs, func(cli client.QueryClient, addr string) {
			readEntry0 := fileservice.IOEntry{
				Offset:      10,
				Size:        2,
				ToCacheData: fileservice.CacheOriginalData,
			}
			readEntry1 := fileservice.IOEntry{
				Offset:      20,
				Size:        3,
				ToCacheData: fileservice.CacheOriginalData,
			}
			writeEntry0 := readEntry0
			writeEntry0.Data = []byte{10, 20}
			writeEntry0.ToCacheData = fileservice.CacheDataConstructor{}
			writeEntry1 := readEntry1
			writeEntry1.Data = []byte{30, 40, 50}
			writeEntry1.ToCacheData = fileservice.CacheDataConstructor{}

			err = fs.Write(ctx, fileservice.IOVector{
				FilePath: "foo",
				Entries:  []fileservice.IOEntry{writeEntry0, writeEntry1},
			})
			assert.NoError(t, err)
			iov := &fileservice.IOVector{
				FilePath: "foo",
				Entries:  []fileservice.IOEntry{readEntry0, readEntry1},
			}
			defer iov.Release()
			err = fs.Read(ctx, iov)
			assert.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			req := cli.NewRequest(pb.CmdMethod_GetCacheData)
			req.GetCacheDataRequest = &pb.GetCacheDataRequest{
				MatchRepresentation: true,
				RequestCacheKey: []*pb.RequestCacheKey{
					{
						Index: 0,
						CacheKey: &pb.CacheKey{
							Path: "foo", Representation: fileservice.CacheOriginalData.Format,
							Offset: 10,
							Sz:     2,
						},
					},
					{
						Index: 1,
						CacheKey: &pb.CacheKey{
							Path: "foo", Representation: fileservice.CacheOriginalData.Format,
							Offset: 20,
							Sz:     3,
						},
					},
				},
			}
			resp1, err := cli.SendMessage(ctx, addr, req)
			assert.NoError(t, err)
			defer cli.Release(resp1)
			assert.NotNil(t, resp1.GetCacheDataResponse)
			assert.Equal(t, 2, len(resp1.GetCacheDataResponse.ResponseCacheData))
			assert.Equal(t, pb.ResponseCacheData{Index: 0, Hit: true, Data: []byte{10, 20}},
				*resp1.GetCacheDataResponse.GetResponseCacheData()[0])
			assert.Equal(t, pb.ResponseCacheData{Index: 1, Hit: true, Data: []byte{30, 40, 50}},
				*resp1.GetCacheDataResponse.GetResponseCacheData()[1])

			req.GetCacheDataRequest = &pb.GetCacheDataRequest{
				MatchRepresentation: true,
				RequestCacheKey: []*pb.RequestCacheKey{
					{
						Index: 0,
						CacheKey: &pb.CacheKey{
							Path:   "foo1",
							Offset: 40,
							Sz:     2,
						},
					},
				},
			}
			resp2, err := cli.SendMessage(ctx, addr, req)
			assert.NoError(t, err)
			defer cli.Release(resp2)
			assert.NotNil(t, resp2.GetCacheDataResponse)
			assert.Equal(t, 1, len(resp2.GetCacheDataResponse.ResponseCacheData))
			assert.Equal(t, pb.ResponseCacheData{Index: 0, Hit: false},
				*resp2.GetCacheDataResponse.GetResponseCacheData()[0])

			req.GetCacheDataRequest.MatchRepresentation = false
			legacy, err := cli.SendMessage(ctx, addr, req)
			require.NoError(t, err)
			defer cli.Release(legacy)
			require.Empty(t, legacy.GetCacheDataResponse.ResponseCacheData)
		})
	})

	t.Run("bad request", func(t *testing.T) {
		runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			req := cli.NewRequest(pb.CmdMethod_GetCacheData)
			_, err := cli.SendMessage(ctx, addr, req)
			assert.Error(t, err)
			assert.Equal(t, "internal error: bad request", err.Error())
		})
	})

	t.Run("unsupported cmd", func(t *testing.T) {
		runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			req := cli.NewRequest(pb.CmdMethod(90))
			_, err := cli.SendMessage(ctx, addr, req)
			assert.Error(t, err)
			assert.Equal(t, "not supported: 90 not support in current version", err.Error())
		})
	})
}

func TestQueryService_RemoteStatsInfo(t *testing.T) {
	defer leaktest.AfterTest(t)()
	cn := metadata.CNService{
		ServiceID: "s1",
	}

	t.Run("main", func(t *testing.T) {
		runTestWithQueryService(t, cn, nil, func(cli client.QueryClient, addr string) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
			defer cancel()
			req := cli.NewRequest(pb.CmdMethod_GetStatsInfo)
			req.GetStatsInfoRequest = &pb.GetStatsInfoRequest{
				StatsInfoKey: &statsinfo.StatsInfoKey{
					DatabaseID: 1,
					TableID:    2,
				},
			}
			resp, err := cli.SendMessage(ctx, addr, req)
			assert.NoError(t, err)
			defer cli.Release(resp)
			assert.NotNil(t, resp.GetStatsInfoResponse)
			assert.NotNil(t, resp.GetStatsInfoResponse.StatsInfo)
			assert.NotEqual(t, 0, resp.GetStatsInfoResponse.StatsInfo.TableCnt)
		})
	})
}
