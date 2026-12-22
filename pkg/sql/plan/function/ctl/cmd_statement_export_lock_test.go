// Copyright 2022 Matrix Origin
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

package ctl

import (
	"context"
	"errors"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type statementExportBarrierEngine struct {
	engine.Engine
	frontier timestamp.Timestamp
	err      error
}

func (e *statementExportBarrierEngine) AcquireLogtailReadBarrier(context.Context) (timestamp.Timestamp, error) {
	return e.frontier, e.err
}

type statementExportAdmissionEngine struct {
	engine.Engine
	read func(context.Context) (timestamp.Timestamp, error)
}

func (e *statementExportAdmissionEngine) LatestLogtailAdmissionTime(ctx context.Context) (timestamp.Timestamp, error) {
	return e.read(ctx)
}

type statementExportAppliedEngine struct {
	engine.Engine
	wait func(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error)
}

func TestStatementExportLockRequiresLoggerAndTransaction(t *testing.T) {
	proc := &process.Process{
		Ctx:  defines.AttachAccountId(t.Context(), 0),
		Base: &process.BaseProcess{SessionInfo: process.SessionInfo{User: "root"}},
	}
	_, err := handleStatementExportLock(proc, cn, "0:write", nil)
	require.ErrorContains(t, err, "requires the system logger")

	proc.Base.SessionInfo.User = "mo_logger"
	_, err = handleStatementExportLock(proc, cn, "256:write", nil)
	require.ErrorContains(t, err, "invalid statement export lock shard")

	_, err = handleStatementExportLock(proc, cn, "0:write", nil)
	require.ErrorContains(t, err, "requires an explicit pessimistic RC transaction")
}

func (e *statementExportAppliedEngine) WaitLogtailAppliedSnapshot(ctx context.Context, target timestamp.Timestamp) (timestamp.Timestamp, error) {
	return e.wait(ctx, target)
}

func TestStatementExportVisibilityBarrier(t *testing.T) {
	target := timestamp.Timestamp{PhysicalTime: 100}
	frontier := target.Next()
	storage := &statementExportBarrierEngine{frontier: frontier}
	got, err := statementExportSnapshot(t.Context(), storage, target)
	require.NoError(t, err)
	require.Equal(t, frontier, got)
	got, err = statementExportSnapshot(t.Context(), &engine.EntireEngine{Engine: &engine.EntireEngine{Engine: storage}}, target)
	require.NoError(t, err)
	require.Equal(t, frontier, got)
	got, err = statementExportSnapshot(t.Context(), storage, frontier.Next())
	require.NoError(t, err)
	require.Equal(t, frontier.Next(), got)
	storage.err = errors.New("barrier unavailable")
	_, err = statementExportSnapshot(t.Context(), storage, target)
	require.ErrorIs(t, err, storage.err)
	storage.err = nil
	storage.frontier = timestamp.Timestamp{}
	_, err = statementExportSnapshot(t.Context(), storage, target)
	require.ErrorContains(t, err, "empty statement export logtail barrier")
	_, err = statementExportSnapshot(t.Context(), nil, target)
	require.Error(t, err)
}

func TestStatementExportAppliedWatermark(t *testing.T) {
	target := timestamp.Timestamp{PhysicalTime: 100}
	current := &statementExportAppliedEngine{wait: func(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
		require.Equal(t, target, ts)
		return ts.Next(), nil
	}}
	require.NoError(t, waitStatementExportApplied(t.Context(), current, target))
	current.wait = func(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) { return ts, nil }
	require.Error(t, waitStatementExportApplied(t.Context(), current, target))
	waitErr := errors.New("applied watermark unavailable")
	current.wait = func(context.Context, timestamp.Timestamp) (timestamp.Timestamp, error) {
		return timestamp.Timestamp{}, waitErr
	}
	require.ErrorIs(t, waitStatementExportApplied(t.Context(), current, target), waitErr)
	calls := 0
	admission := &statementExportAdmissionEngine{read: func(context.Context) (timestamp.Timestamp, error) {
		calls++
		if calls == 1 {
			// An earlier generation's transaction waiter is ahead of replay.
			return timestamp.Timestamp{}, nil
		}
		return target, nil
	}}
	require.NoError(t, waitStatementExportApplied(t.Context(), admission, target))
	require.Equal(t, 2, calls)
	ctx, cancel := context.WithCancel(t.Context())
	admission.read = func(context.Context) (timestamp.Timestamp, error) {
		cancel()
		return timestamp.Timestamp{}, nil
	}
	require.ErrorIs(t, waitStatementExportApplied(ctx, admission, target), context.Canceled)
	admissionErr := errors.New("admission watermark unavailable")
	admission.read = func(context.Context) (timestamp.Timestamp, error) { return timestamp.Timestamp{}, admissionErr }
	require.ErrorIs(t, waitStatementExportApplied(t.Context(), admission, target), admissionErr)
	require.Error(t, waitStatementExportApplied(t.Context(), nil, target))
}
