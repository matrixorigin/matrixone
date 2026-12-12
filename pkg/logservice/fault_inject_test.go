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

package logservice

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/lni/dragonboat/v4"
	"github.com/lni/vfs"
	"github.com/stretchr/testify/require"

	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

func TestLogServiceFaultControlGate(t *testing.T) {
	ctx := context.Background()
	req := pb.Request{Method: pb.FAULT_INJECT, FaultInjectRequest: &pb.FaultInjectRequest{
		Method: fault.StatusFault,
	}}
	s := &Service{}
	resp, _ := s.handle(ctx, req, nil)
	require.Error(t, toError(ctx, resp))

	s.cfg.EnableFaultInjection = true
	if !logFaultControlCompiled {
		resp, _ = s.handle(ctx, req, nil)
		require.ErrorContains(t, toError(ctx, resp), "unavailable in this build")
		return
	}
	resp, _ = s.handle(ctx, pb.Request{Method: pb.FAULT_INJECT}, nil)
	require.Error(t, toError(ctx, resp))
	resp, _ = s.handle(ctx, req, nil)
	require.NoError(t, toError(ctx, resp))
	require.Contains(t, resp.FaultInjectResult, "disabled")
}

func TestStandbyRetryHonorsCancellationDuringBackoff(t *testing.T) {
	cfg := ClientConfig{} // validation fails before any network request
	require.Error(t, cfg.ValidateStandbyClient())
	cancelled, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	require.Nil(t, NewStandbyClientWithRetry(cancelled, "", cfg))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	backoffStarted := make(chan struct{}, 1)
	done := make(chan StandbyClient, 1)
	go func() {
		done <- newStandbyClientWithRetry(ctx, "", cfg, func() {
			select {
			case backoffStarted <- struct{}{}:
			default:
			}
		})
	}()
	select {
	case <-backoffStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("standby retry never entered backoff")
	}
	cancel()
	select {
	case client := <-done:
		require.Nil(t, client)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("standby retry ignored caller cancellation during backoff")
	}
}

func TestInjectFaultHonorsCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := InjectFault(ctx, "", "127.0.0.1:1", fault.StatusFault, "")
	require.ErrorIs(t, err, context.Canceled)
}

func TestLogServiceOneShotFaultPhases(t *testing.T) {
	ctx := context.Background()
	fault.Disable()
	require.True(t, fault.Enable())
	t.Cleanup(func() { fault.Disable() })
	s := &Service{cfg: Config{EnableFaultInjection: true}}
	if !logFaultControlCompiled {
		for _, point := range []string{
			"logservice_append_before_commit",
			"logservice_append_wal_before_commit",
			"logservice_append_wal_reply_lost",
		} {
			require.NoError(t, fault.AddFaultPoint(ctx, point, "1:1::", "return", 0, "", false))
		}
		require.False(t, s.shouldFailAppendBeforeCommit(ctx, false))
		require.False(t, s.shouldFailAppendBeforeCommit(ctx, true))
		require.False(t, s.shouldDropLogServiceReply(ctx, pb.APPEND, true))
		return
	}

	for _, tc := range []struct {
		method pb.MethodType
		point  string
		tnWAL  bool
	}{
		{pb.APPEND, "logservice_append_before_commit", false},
		{pb.APPEND, "logservice_append_wal_before_commit", true},
	} {
		require.NoError(t, fault.AddFaultPoint(ctx, tc.point, "1:1::", "return", 0, "", false))
		req := pb.Request{Method: tc.method}
		if tc.tnWAL {
			req.LogRequest.TNID = 1
		}
		resp, _ := s.handle(ctx, req, nil)
		require.ErrorIs(t, toError(ctx, resp), dragonboat.ErrTimeout)
		var points []fault.Point
		require.NoError(t, json.Unmarshal([]byte(fault.ListAllFaultPoints()), &points))
		require.Len(t, points, 1)
		require.Equal(t, tc.point, points[0].Name)
		require.Equal(t, int64(1), points[0].Count)
		_, err := fault.RemoveFaultPoint(ctx, tc.point)
		require.NoError(t, err)
	}

	point := "logservice_append_wal_reply_lost"
	require.NoError(t, fault.AddFaultPoint(ctx, point, "1:1::", "return", 0, "", false))
	require.True(t, s.shouldDropLogServiceReply(ctx, pb.APPEND, true))
	require.False(t, s.shouldDropLogServiceReply(ctx, pb.APPEND, true))
	require.False(t, s.shouldDropLogServiceReply(ctx, pb.FAULT_INJECT, false))

	require.NoError(t, fault.AddFaultPoint(ctx, point, "1:1::", "wait", 0, "", false))
	cancelCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	started := time.Now()
	require.True(t, s.shouldDropLogServiceReply(cancelCtx, pb.APPEND, true))
	require.Less(t, time.Since(started), 500*time.Millisecond)
	_, err := fault.RemoveFaultPoint(ctx, point)
	require.NoError(t, err)
}

func TestLogServiceFaultRPC(t *testing.T) {
	gen := newTestServiceConfigGenerator(vfs.NewStrictMem())
	service, cfg, err := newTestService(func() Config {
		c := gen()
		c.EnableFaultInjection = true
		return c
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	address := cfg.ServiceAddresses[0]
	status, err := InjectFault(ctx, service.ID(), address, fault.StatusFault, "")
	if !logFaultControlCompiled {
		require.ErrorContains(t, err, "unavailable in this build")
		return
	}
	require.NoError(t, err)
	require.Contains(t, status, "disabled")
	_, err = InjectFault(ctx, service.ID(), address, fault.EnableFault, "")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = InjectFault(context.Background(), service.ID(), address, fault.DisableFault, "")
	})
	status, err = InjectFault(ctx, service.ID(), address, fault.StatusFault, "")
	require.NoError(t, err)
	require.Contains(t, status, "enabled")

	writer, err := NewClient(ctx, service.ID(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Close()) })
	point := "logservice_append_wal_reply_lost"
	_, err = InjectFault(ctx, service.ID(), address, fault.AddFault,
		point+"#1:1::#return#0##false")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = InjectFault(context.Background(), service.ID(), address, fault.RemoveFault, point)
	})
	record := writer.GetLogRecord(len("lost-reply"))
	copy(record.Payload(), "lost-reply")
	attempt, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	_, err = writer.(*managedClient).client.append(attempt, record)
	stop()
	require.Error(t, err, "server dropped the response after committing")

	list, err := InjectFault(ctx, service.ID(), address, fault.ListFault, "")
	require.NoError(t, err)
	var points []fault.Point
	require.NoError(t, json.Unmarshal([]byte(list), &points))
	require.Len(t, points, 1)
	require.Equal(t, point, points[0].Name)
	require.Equal(t, int64(1), points[0].Count)

	reader, err := NewClient(ctx, service.ID(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	records, _, err := reader.Read(ctx, 1, 1<<20)
	require.NoError(t, err)
	found := false
	for _, got := range records {
		if len(got.Data) >= 12 && string(got.Payload()) == "lost-reply" {
			found = true
		}
	}
	require.True(t, found, "committed record must be readable after a lost reply")
}
