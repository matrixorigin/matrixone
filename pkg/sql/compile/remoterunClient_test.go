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

package compile

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cnservice/cnclient"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/morpc/mock_morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/pipeline"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/value_scan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ cnclient.PipelineClient = new(testPipelineClient)

type testPipelineClient struct {
	genStream func(context.Context, string) (morpc.Stream, error)
}

func (tPCli *testPipelineClient) NewStream(ctx context.Context, backend string) (morpc.Stream, error) {
	return tPCli.genStream(ctx, backend)
}

func (tPCli *testPipelineClient) Raw() morpc.RPCClient {
	//TODO implement me
	panic("implement me")
}

func (tPCli *testPipelineClient) Close() error {
	//TODO implement me
	panic("implement me")
}

func TestNewMessageSenderOnClientCleansUpStreamOnReceiveError(t *testing.T) {
	sid := t.Name()
	runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tPCli := &testPipelineClient{
		genStream: func(ctx context.Context, s string) (morpc.Stream, error) {
			stream := mock_morpc.NewMockStream(ctrl)
			stream.EXPECT().Receive().Return(nil, moerr.NewInternalErrorNoCtx("return error")).AnyTimes()
			stream.EXPECT().Close(true).Return(nil)
			return stream, nil
		},
	}

	runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.PipelineClient, tPCli)

	client, err := newMessageSenderOnClient(
		context.Background(),
		sid,
		"addr",
		mpool.MustNewZero(),
		nil,
	)
	assert.Error(t, err)
	assert.Nil(t, client)
}

func TestNewMessageSenderOnClientSetsDeadlineBeforeNewStream(t *testing.T) {
	sid := t.Name()
	runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	tPCli := &testPipelineClient{
		genStream: func(ctx context.Context, backend string) (morpc.Stream, error) {
			_, ok := ctx.Deadline()
			require.True(t, ok)
			require.Equal(t, "addr", backend)

			stream := mock_morpc.NewMockStream(ctrl)
			stream.EXPECT().Receive().Return(make(chan morpc.Message), nil)
			stream.EXPECT().Close(true).Return(nil)
			return stream, nil
		},
	}
	runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.PipelineClient, tPCli)

	client, err := newMessageSenderOnClient(
		context.Background(),
		sid,
		"addr",
		mpool.MustNewZero(),
		nil,
	)
	require.NoError(t, err)
	require.NotNil(t, client)
	require.True(t, client.useInternalTimeout)
	require.NotNil(t, client.ctxCancel)

	client.close()
}

func TestNewMessageSenderOnClientReturnsErrorWithoutPipelineClient(t *testing.T) {
	sid := t.Name()
	runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())

	client, err := newMessageSenderOnClient(
		context.Background(),
		sid,
		"addr",
		mpool.MustNewZero(),
		nil,
	)
	require.Error(t, err)
	require.Nil(t, client)
	require.Contains(t, err.Error(), "pipeline client is not initialized")
}

func TestNewMessageSenderOnClientReturnsErrorWithoutServiceRuntime(t *testing.T) {
	client, err := newMessageSenderOnClient(
		context.Background(),
		t.Name(),
		"addr",
		mpool.MustNewZero(),
		nil,
	)
	require.Error(t, err)
	require.Nil(t, client)
	require.Contains(t, err.Error(), "service runtime is not initialized")
}

func TestPipelineStreamReuseRuntimeGate(t *testing.T) {
	sid := t.Name()
	runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
	require.True(t, pipelineStreamReuseEnabled(sid))
	runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.EnablePipelineStreamReuse, false)
	require.False(t, pipelineStreamReuseEnabled(sid))
	runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.EnablePipelineStreamReuse, true)
	require.True(t, pipelineStreamReuseEnabled(sid))
}

func TestMessageSenderBatchCreditProtocol(t *testing.T) {
	ctrl := gomock.NewController(t)
	stream := mock_morpc.NewMockStream(ctrl)
	stream.EXPECT().ID().Return(uint64(17))
	stream.EXPECT().Send(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, request morpc.Message) error {
			message := request.(*pipeline.Message)
			require.Equal(t, pipeline.Method_PipelineBatchAck, message.GetCmd())
			require.Equal(t, uint64(9), message.GetBatchAckSequence())
			return nil
		})

	sender := &messageSenderOnClient{
		ctx:              context.Background(),
		streamSender:     stream,
		requestFinishAck: true,
		pendingBatchAck:  9,
	}
	request := &pipeline.Message{}
	sender.requestStreamProtocols(request)
	require.Equal(t, pipeline.StreamTeardownMode_FinishAck, request.GetRequestedTeardownMode())
	require.Equal(t, pipelineBatchCreditCount, request.GetRequestedBatchCreditCount())
	require.Equal(t, pipelineBatchCreditBytes, request.GetRequestedBatchCreditBytes())
	require.NoError(t, sender.acknowledgeRemoteBatch())
	require.Zero(t, sender.pendingBatchAck)
}

func TestNewMessageSenderOnClientReturnsErrorOnNilStream(t *testing.T) {
	sid := t.Name()
	runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())

	tPCli := &testPipelineClient{
		genStream: func(ctx context.Context, backend string) (morpc.Stream, error) {
			return nil, nil
		},
	}
	runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.PipelineClient, tPCli)

	client, err := newMessageSenderOnClient(
		context.Background(),
		sid,
		"addr",
		mpool.MustNewZero(),
		nil,
	)
	require.Error(t, err)
	require.Nil(t, client)
	require.Contains(t, err.Error(), "pipeline stream is not initialized")
}

func TestMessageSenderOnClientNegotiatedStreamTeardown(t *testing.T) {
	t.Run("negotiated retry terminal needs explicit cleanup authorization", func(t *testing.T) {
		sender := &messageSenderOnClient{expectedEnd: pipeline.Method_PrepareDoneNotifyMessage}
		message := &pipeline.Message{
			Cmd:                  pipeline.Method_PrepareDoneNotifyMessage,
			Sid:                  pipeline.Status_MessageEnd,
			AcceptedTeardownMode: pipeline.StreamTeardownMode_FinishAck,
		}
		sender.markTerminal(message, false)
		require.True(t, sender.terminalNegotiated)
		require.False(t, sender.reuseEligible)
		sender.prepareForLocalCleanup()
		require.True(t, sender.reuseEligible)
	})

	t.Run("accepted FIN ACK reuses backend", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stream := mock_morpc.NewMockStream(ctrl)
		responses := make(chan morpc.Message, 1)
		responses <- &pipeline.Message{
			Id:                   7,
			Cmd:                  pipeline.Method_PipelineStreamFinishAck,
			Sid:                  pipeline.Status_MessageEnd,
			AcceptedTeardownMode: pipeline.StreamTeardownMode_FinishAck,
		}
		stream.EXPECT().ID().Return(uint64(7))
		stream.EXPECT().Send(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, request morpc.Message) error {
				message := request.(*pipeline.Message)
				require.Equal(t, pipeline.Method_PipelineStreamFinish, message.GetCmd())
				require.Equal(t, pipeline.Status_Last, message.GetSid())
				return nil
			})
		stream.EXPECT().Close(false).Return(nil)
		sender := &messageSenderOnClient{
			ctx:           context.Background(),
			streamSender:  stream,
			receiveCh:     responses,
			safeToClose:   true,
			reuseEligible: true,
		}
		sender.close()
		sender.close()
	})

	t.Run("legacy End closes backend", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stream := mock_morpc.NewMockStream(ctrl)
		stream.EXPECT().Close(true).Return(nil)
		sender := &messageSenderOnClient{
			ctx:          context.Background(),
			streamSender: stream,
			safeToClose:  true,
		}
		sender.close()
	})

	for _, tt := range []struct {
		name         string
		closeChannel bool
	}{
		{name: "closed receive channel releases stream ownership", closeChannel: true},
		{name: "nil receive message releases stream ownership"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			stream := mock_morpc.NewMockStream(ctrl)
			responses := make(chan morpc.Message, 1)
			if tt.closeChannel {
				close(responses)
			} else {
				responses <- nil
			}
			stream.EXPECT().Close(true).Return(nil).Times(1)
			sender := &messageSenderOnClient{
				ctx:           context.Background(),
				streamSender:  stream,
				receiveCh:     responses,
				reuseEligible: true,
			}

			message, err := sender.receiveMessage()
			require.Nil(t, message)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrStreamClosed))
			require.True(t, sender.receiveClosed)
			require.False(t, sender.reuseEligible)

			sender.close()
			sender.close()
		})
	}

	t.Run("peer close while waiting for FIN ACK poisons backend", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stream := mock_morpc.NewMockStream(ctrl)
		responses := make(chan morpc.Message)
		close(responses)
		stream.EXPECT().ID().Return(uint64(13))
		stream.EXPECT().Send(gomock.Any(), gomock.Any()).Return(nil)
		stream.EXPECT().Close(true).Return(nil)
		sender := &messageSenderOnClient{
			ctx:           context.Background(),
			streamSender:  stream,
			receiveCh:     responses,
			safeToClose:   true,
			reuseEligible: true,
		}

		sender.close()
		require.True(t, sender.receiveClosed)
		require.False(t, sender.reuseEligible)
	})

	t.Run("malformed FIN ACK poisons backend", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stream := mock_morpc.NewMockStream(ctrl)
		responses := make(chan morpc.Message, 1)
		responses <- &pipeline.Message{Id: 9, Cmd: pipeline.Method_PipelineStreamFinishAck, Sid: pipeline.Status_MessageEnd}
		stream.EXPECT().ID().Return(uint64(9))
		stream.EXPECT().Send(gomock.Any(), gomock.Any()).Return(nil)
		stream.EXPECT().Close(true).Return(nil)
		sender := &messageSenderOnClient{
			ctx:           context.Background(),
			streamSender:  stream,
			receiveCh:     responses,
			safeToClose:   true,
			reuseEligible: true,
		}
		sender.close()
	})

	t.Run("query cancellation after End poisons backend", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stream := mock_morpc.NewMockStream(ctrl)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		stream.EXPECT().Close(true).Return(nil)
		sender := &messageSenderOnClient{
			ctx:           ctx,
			streamSender:  stream,
			receiveCh:     make(chan morpc.Message),
			safeToClose:   true,
			reuseEligible: true,
		}
		sender.close()
	})

	t.Run("successful local cleanup cancellation still reuses backend", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stream := mock_morpc.NewMockStream(ctrl)
		ctx, cancel := context.WithCancel(context.Background())
		responses := make(chan morpc.Message, 1)
		responses <- &pipeline.Message{
			Id:                   11,
			Cmd:                  pipeline.Method_PipelineStreamFinishAck,
			Sid:                  pipeline.Status_MessageEnd,
			AcceptedTeardownMode: pipeline.StreamTeardownMode_FinishAck,
		}
		stream.EXPECT().ID().Return(uint64(11))
		stream.EXPECT().Send(gomock.Any(), gomock.Any()).Return(nil)
		stream.EXPECT().Close(false).Return(nil)
		sender := &messageSenderOnClient{
			ctx:           ctx,
			streamSender:  stream,
			receiveCh:     responses,
			safeToClose:   true,
			reuseEligible: true,
		}
		sender.prepareForLocalCleanup()
		cancel()
		sender.close()
	})

	t.Run("cancellation before cleanup completion poisons backend", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stream := mock_morpc.NewMockStream(ctrl)
		pipelineCtx, cancelPipeline := context.WithCancel(context.Background())
		stream.EXPECT().Close(true).Return(nil)
		sender := &messageSenderOnClient{
			ctx:           pipelineCtx,
			streamSender:  stream,
			receiveCh:     make(chan morpc.Message),
			safeToClose:   true,
			reuseEligible: true,
		}
		cancelPipeline()
		sender.close()
	})

	t.Run("FIN ACK timeout poisons backend", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stream := mock_morpc.NewMockStream(ctrl)
		stream.EXPECT().ID().Return(uint64(10))
		stream.EXPECT().Send(gomock.Any(), gomock.Any()).Return(nil)
		stream.EXPECT().Close(true).Return(nil)
		oldTimeout := pipelineStreamFinishClientTimeout
		pipelineStreamFinishClientTimeout = 10 * time.Millisecond
		t.Cleanup(func() { pipelineStreamFinishClientTimeout = oldTimeout })
		sender := &messageSenderOnClient{
			ctx:           context.Background(),
			streamSender:  stream,
			receiveCh:     make(chan morpc.Message),
			safeToClose:   true,
			reuseEligible: true,
		}
		sender.close()
	})

	t.Run("clean StopSending End reuses backend", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		stream := mock_morpc.NewMockStream(ctrl)
		responses := make(chan morpc.Message, 2)
		responses <- &pipeline.Message{
			Id:                   12,
			Cmd:                  pipeline.Method_PipelineMessage,
			Sid:                  pipeline.Status_MessageEnd,
			AcceptedTeardownMode: pipeline.StreamTeardownMode_FinishAck,
		}
		responses <- &pipeline.Message{
			Id:                   12,
			Cmd:                  pipeline.Method_PipelineStreamFinishAck,
			Sid:                  pipeline.Status_MessageEnd,
			AcceptedTeardownMode: pipeline.StreamTeardownMode_FinishAck,
		}
		stream.EXPECT().ID().Return(uint64(12)).Times(2)
		gomock.InOrder(
			stream.EXPECT().Send(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request morpc.Message) error {
					require.Equal(t, pipeline.Method_StopSending, request.(*pipeline.Message).GetCmd())
					return nil
				}),
			stream.EXPECT().Send(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request morpc.Message) error {
					require.Equal(t, pipeline.Method_PipelineStreamFinish, request.(*pipeline.Message).GetCmd())
					return nil
				}),
		)
		stream.EXPECT().Close(false).Return(nil)
		sender := &messageSenderOnClient{
			ctx:                      context.Background(),
			streamSender:             stream,
			receiveCh:                responses,
			safeToClose:              false,
			expectedEnd:              pipeline.Method_PipelineMessage,
			allowCleanupCancellation: true,
		}
		sender.close()
	})
}

func TestRemoteRun(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	catalog.SetupDefines("")

	proc := testutil.NewProcess(t)
	proc.Ctx = context.WithValue(proc.Ctx, defines.TenantIDKey{}, uint32(0))

	tPCli := &testPipelineClient{
		genStream: func(ctx context.Context, s string) (morpc.Stream, error) {
			stream := mock_morpc.NewMockStream(ctrl)
			stream.EXPECT().Receive().Return(nil, nil).AnyTimes()
			stream.EXPECT().ID().Return(uint64(3)).AnyTimes()
			stream.EXPECT().Send(gomock.Any(), gomock.Any()).Return(moerr.NewInternalErrorNoCtx("send error")).AnyTimes()
			return stream, nil
		},
	}

	runtime.ServiceRuntime("").SetGlobalVariables(runtime.PipelineClient, tPCli)

	fault.Enable()
	fault.AddFaultPoint(ctx, "inject_send_pipeline", ":::", "echo", 0, "test_tbl", false)

	txnCli, txnOp := newTestTxnClientAndOp(ctrl)
	proc.Base.TxnClient = txnCli
	proc.Base.TxnOperator = txnOp

	sql := "insert into test_tbl values (1,1)"
	c := NewCompile("test", "test", sql, "", "", newStubEngine(), proc, nil, false, nil, time.Now())
	c.anal = &AnalyzeModule{qry: &plan.Query{}}

	// if the root operator is connector.
	s1 := &Scope{
		Proc:          proc,
		RootOp:        connector.NewArgument(),
		ScopeAnalyzer: &ScopeAnalyzer{isStoped: true},
	}
	s1.RootOp.(*connector.Connector).Reg = &process.WaitRegister{
		Ch2: make(chan process.PipelineSignal, 1),
	}
	// ch, err1 := sender.streamSender.Receive()
	// require.Nil(t, err1)
	// sender.receiveCh = ch

	_, err := s1.remoteRun(c)
	assert.Error(t, err)
}

func TestIssue27757RemoteRunCancellationClassification(t *testing.T) {
	oldRuntime := runtime.ServiceRuntime("")
	testRuntime := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", testRuntime)
	t.Cleanup(func() {
		runtime.SetupServiceBasedRuntime("", oldRuntime)
	})
	catalog.SetupDefines("")

	substantiveErr := moerr.NewInternalErrorNoCtx("remote execution failed")
	tests := []struct {
		name        string
		cancelQuery bool
		cancelCause error
		wantErr     error
		wantEvent   process.PipelineEventType
		poison      bool
	}{
		{
			name:      "internal early stop is successful and reuses backend",
			wantEvent: process.EventEnd,
		},
		{
			name:        "query cancellation is terminal and poisons backend",
			cancelQuery: true,
			wantErr:     context.Canceled,
			wantEvent:   process.EventError,
			poison:      true,
		},
		{
			name:        "substantive error is terminal and poisons backend",
			cancelCause: substantiveErr,
			wantErr:     substantiveErr,
			wantEvent:   process.EventError,
			poison:      true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			queryCtx := proc.Base.GetContextBase().BuildQueryCtx(proc.GetTopContext())
			_, cancelQuery := process.GetQueryCtxFromProc(proc)
			t.Cleanup(cancelQuery)
			proc.BuildPipelineContext(queryCtx)
			txnCli, txnOp := newTestTxnClientAndOp(ctrl)
			proc.Base.TxnClient = txnCli
			proc.Base.TxnOperator = txnOp

			responses := make(chan morpc.Message, 2)
			stream := mock_morpc.NewMockStream(ctrl)
			stream.EXPECT().Receive().Return(responses, nil)
			stream.EXPECT().ID().Return(uint64(27757)).AnyTimes()
			stream.EXPECT().Send(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, request morpc.Message) error {
					message := request.(*pipeline.Message)
					switch message.GetCmd() {
					case pipeline.Method_PipelineMessage:
						if tt.cancelQuery {
							cancelQuery()
						} else {
							proc.Cancel(tt.cancelCause)
						}
					case pipeline.Method_StopSending:
						responses <- &pipeline.Message{
							Id:                   27757,
							Cmd:                  pipeline.Method_PipelineMessage,
							Sid:                  pipeline.Status_MessageEnd,
							AcceptedTeardownMode: pipeline.StreamTeardownMode_FinishAck,
						}
					case pipeline.Method_PipelineStreamFinish:
						responses <- &pipeline.Message{
							Id:                   27757,
							Cmd:                  pipeline.Method_PipelineStreamFinishAck,
							Sid:                  pipeline.Status_MessageEnd,
							AcceptedTeardownMode: pipeline.StreamTeardownMode_FinishAck,
						}
					}
					return nil
				}).AnyTimes()
			stream.EXPECT().Close(tt.poison).Return(nil)
			testRuntime.SetGlobalVariables(runtime.PipelineClient, &testPipelineClient{
				genStream: func(context.Context, string) (morpc.Stream, error) {
					return stream, nil
				},
			})

			c := NewCompile(
				"local-cn:6002",
				"test",
				"select id from ivf_entries order by distance limit 10",
				"",
				"",
				newStubEngine(),
				proc,
				nil,
				false,
				nil,
				time.Now(),
			)
			c.anal = &AnalyzeModule{qry: &plan.Query{}}

			reg := process.NewPipelineEdge(1, 0)
			root := connector.NewArgument().WithReg(reg)
			t.Cleanup(root.Release)
			s := &Scope{
				Magic:         Remote,
				Proc:          proc,
				RootOp:        root,
				ScopeAnalyzer: &ScopeAnalyzer{},
				NodeInfo:      engine.Node{Addr: "remote-cn:6002", Mcpu: 1},
			}

			runErr := s.RemoteRun(c)
			if tt.wantErr == nil {
				require.NoError(t, runErr)
			} else {
				require.ErrorIs(t, runErr, tt.wantErr)
			}
			select {
			case signal := <-reg.Ch2:
				_, terminalErr := signal.Action()
				require.Equal(t, tt.wantEvent, signal.EventType)
				if tt.wantErr == nil {
					require.NoError(t, terminalErr)
				} else {
					require.ErrorIs(t, terminalErr, tt.wantErr)
				}
			case <-time.After(time.Second):
				t.Fatal("remote cleanup did not terminate its receiver")
			}
		})
	}
}

func TestRemoteRunFailureReleasesPendingRetainedDispatchAttach(t *testing.T) {
	oldRuntime := runtime.ServiceRuntime("")
	testRuntime := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", testRuntime)
	_ = colexec.NewServer("")
	t.Cleanup(func() {
		runtime.SetupServiceBasedRuntime("", oldRuntime)
	})

	runErr := moerr.NewInternalErrorNoCtx("injected new stream failure")
	var newStreamCalled atomic.Bool
	testRuntime.SetGlobalVariables(runtime.PipelineClient, &testPipelineClient{
		genStream: func(context.Context, string) (morpc.Stream, error) {
			newStreamCalled.Store(true)
			return nil, runErr
		},
	})

	ctrl := gomock.NewController(t)
	catalog.SetupDefines("")
	proc := testutil.NewProcess(t)
	accountCtx := defines.AttachAccountId(context.Background(), catalog.System_Account)
	proc.ReplaceTopCtx(accountCtx)
	queryCtx := proc.Base.GetContextBase().BuildQueryCtx(accountCtx)
	proc.BuildPipelineContext(queryCtx)
	txnCli, txnOp := newTestTxnClientAndOp(ctrl)
	proc.Base.TxnClient = txnCli
	proc.Base.TxnOperator = txnOp

	c := NewCompile("local-cn:6002", "test", "select 1", "", "", newStubEngine(), proc, nil, false, nil, time.Now())
	c.anal = &AnalyzeModule{qry: &plan.Query{}}

	uid := uuid.Must(uuid.NewV7())
	child := value_scan.NewArgument()
	defer child.Release()
	root := dispatch.NewArgument()
	defer root.Release()
	root.FuncId = dispatch.SendToAllFunc
	root.RemoteRegs = []colexec.ReceiveInfo{{Uuid: uid}}
	root.AppendChild(child)
	s := &Scope{
		Magic:    Remote,
		Proc:     proc,
		RootOp:   root,
		NodeInfo: engine.Node{Addr: "remote-cn:6002", Mcpu: 1},
	}

	registrations, err := registerLocalDispatchReceivers([]*Scope{s}, c.addr)
	require.NoError(t, err)
	defer registrations.cleanup()
	registeredProc, notifyCh, err := (&messageReceiverOnServer{
		colexecServer: colexec.GetServer(""),
		connectionCtx: context.Background(),
		messageCtx:    context.Background(),
	}).TryGetProcByUuid(uid)
	require.NoError(t, err)
	require.Same(t, proc, registeredProc)

	pendingDone := make(chan string, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		select {
		case notifyCh <- &process.WrapCs{Uid: uid, Err: make(chan error, 1)}:
			pendingDone <- "attached"
		case <-proc.Ctx.Done():
			pendingDone <- "canceled"
		}
	}()
	<-started
	select {
	case result := <-pendingDone:
		t.Fatalf("pending remote notify completed before RemoteRun failed: %s", result)
	default:
	}

	start := time.Now()
	err = s.RemoteRun(c)
	require.Less(t, time.Since(start), time.Second)
	require.True(t, newStreamCalled.Load(), "test must reach the injected NewStream failure")
	require.ErrorIs(t, err, runErr)
	require.ErrorIs(t, context.Cause(proc.Ctx), runErr)
	select {
	case result := <-pendingDone:
		require.Equal(t, "canceled", result)
	case <-time.After(time.Second):
		t.Fatal("RemoteRun failure did not release the pending retained-root attach")
	}
	registrations.cleanup()
	registeredProc, notifyCh, ok := colexec.GetServer("").GetProcByUuid(uid, false)
	require.False(t, ok)
	require.Nil(t, registeredProc)
	require.Nil(t, notifyCh)
}

func TestGroupConcatRemoteTerminal(t *testing.T) {
	for _, tc := range []struct {
		name                            string
		stop, legacy, missing, complete bool
		row                             uint64
	}{
		{"normal cut", false, false, false, true, 3},
		{"normal clean", false, false, false, true, 0},
		{"delayed cut", true, false, false, true, 3},
		{"delayed clean", true, false, false, true, 0},
		{"delayed assignment", true, false, false, true, 3},
		{"legacy error", false, true, false, false, 0},
		{"delayed legacy error", true, true, false, false, 0},
		{"unconfirmed", false, false, false, false, 0},
		{"delayed unconfirmed", true, false, false, false, 0},
		{"closed stream", true, false, true, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.SetStmtProfile(&process.StmtProfile{})
			proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", false)
			proc.Base.SessionInfo.SqlMode = "STRICT_TRANS_TABLES"
			proc.BeginGroupConcatAttempt()
			attempt := proc.GroupConcatAttempt()
			require.NotNil(t, attempt)
			terminal := &pipeline.Message{Cmd: pipeline.Method_PipelineMessage, Sid: pipeline.Status_MessageEnd}
			receiver := &messageReceiverOnServer{groupConcatCut: tc.row, groupConcatComplete: tc.complete, maxMessageSize: 1 << 20}
			require.NoError(t, receiver.setTerminalAnalysis(terminal))
			if tc.legacy {
				terminal.SetMoError(proc.Ctx, moerr.NewGroupConcatCut(proc.Ctx, 1))
			}
			if tc.name == "delayed assignment" {
				terminal.SetMoError(proc.Ctx, moerr.NewAssignmentValueTruncated(proc.Ctx, "destination failed"))
			}
			responses := make(chan morpc.Message, 1)
			input := batch.NewWithSize(1)
			input.Vecs[0] = testutil.MakeVarcharVector([]string{"abcd"}, nil, proc.Mp())
			input.SetRowCount(1)
			data, err := input.MarshalBinary()
			input.Clean(proc.Mp())
			require.NoError(t, err)
			responses <- &pipeline.Message{Data: data, Sid: pipeline.Status_Last, BatchSequence: 9}
			stream := mock_morpc.NewMockStream(gomock.NewController(t))
			stream.EXPECT().ID().Return(uint64(17)).AnyTimes()
			stream.EXPECT().Close(true).Return(nil)
			ack := stream.EXPECT().Send(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req morpc.Message) error {
				require.Equal(t, pipeline.Method_PipelineBatchAck, req.(*pipeline.Message).GetCmd())
				require.EqualValues(t, 9, req.(*pipeline.Message).GetBatchAckSequence())
				return nil
			})
			local, cancel := context.WithCancel(proc.Ctx)
			defer cancel()
			sender := &messageSenderOnClient{ctx: local, mp: proc.Mp(), streamSender: stream, receiveCh: responses, groupConcat: attempt}
			bat, over, err := sender.receiveBatch()
			require.NoError(t, err)
			require.False(t, over)
			require.Equal(t, "abcd", string(bat.Vecs[0].GetBytesAt(0)))
			bat.Clean(proc.Mp())
			require.NoError(t, sender.acknowledgeRemoteBatch())
			require.NoError(t, proc.GroupConcatCutError())
			if tc.stop {
				cancel()
				stream.EXPECT().Send(gomock.Any(), gomock.Any()).After(ack).DoAndReturn(func(_ context.Context, req morpc.Message) error {
					require.Equal(t, pipeline.Method_StopSending, req.(*pipeline.Message).GetCmd())
					if tc.missing {
						close(responses)
					} else {
						responses <- terminal
					}
					return nil
				})
			} else {
				responses <- terminal
				_, over, err = sender.receiveBatch()
				require.NoError(t, err, "worker must not race destination validation")
				require.True(t, over)
			}
			sender.close()
			require.NoError(t, proc.GetQueryContextError())
			err = proc.GroupConcatCutError()
			switch {
			case tc.legacy:
				require.EqualError(t, err, "Row 1 was cut by GROUP_CONCAT()")
			case tc.row != 0:
				require.EqualError(t, err, "Row 3 was cut by GROUP_CONCAT()")
			case !tc.complete:
				require.ErrorContains(t, err, "complete remote GROUP_CONCAT")
			default:
				require.NoError(t, err)
			}
			if tc.name == "delayed assignment" {
				require.ErrorContains(t, sender.drainErr, "destination failed")
				err = sender.drainErr
			} else {
				require.NoError(t, sender.drainErr)
			}
			committed := false
			attempt.StageWrite(func(context.Context) error { committed = true; return nil },
				func(context.Context, error) error { return nil })
			require.Equal(t, err, attempt.FinishWrites(proc.QueryContext(), err))
			require.Equal(t, err == nil, committed)
			proc.BeginGroupConcatAttempt()
			attempt.Report(9, false)
			require.NoError(t, proc.GroupConcatCutError(), "stale generation")
		})
	}
}
