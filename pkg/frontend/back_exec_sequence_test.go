// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func newProcedureSequenceTestOwner(last string, values map[uint64]string) *Session {
	return &Session{
		seqCurValues:   values,
		seqLastValue:   &last,
		seqObligations: process.NewSequenceObligationSet(),
	}
}

func TestProcedureSequenceState(t *testing.T) {
	procedureCtx := context.WithValue(context.Background(), defines.InSp{}, true)

	t.Run("initializes buffers and inherits previous values", func(t *testing.T) {
		owner := newProcedureSequenceTestOwner("8", map[uint64]string{7: "7", 8: "8"})
		backSes := &backSession{feSessionImpl: feSessionImpl{upstream: owner}}
		proc := &process.Process{Base: &process.BaseProcess{}}

		initProcedureSequenceState(procedureCtx, backSes, proc)

		info := proc.GetSessionInfo()
		require.NotNil(t, info.SeqCurValues)
		require.NotNil(t, info.SeqAddValues)
		require.NotNil(t, info.SeqDeleteKeys)
		require.Equal(t, map[uint64]string{7: "7", 8: "8"}, info.SeqCurValues)
		require.Empty(t, info.SeqAddValues)
		require.Equal(t, []string{"8"}, info.SeqLastValue)
		require.Same(t, owner.seqObligations, info.SeqObligations)
	})

	t.Run("publishes successful statement values and deletions", func(t *testing.T) {
		owner := newProcedureSequenceTestOwner("8", map[uint64]string{7: "7", 8: "8"})
		backSes := &backSession{feSessionImpl: feSessionImpl{upstream: owner}}
		proc := &process.Process{Base: &process.BaseProcess{}}
		initProcedureSequenceState(procedureCtx, backSes, proc)
		info := proc.GetSessionInfo()
		info.SeqAddValues[9] = "9"
		info.SeqDeleteKeys = append(info.SeqDeleteKeys, 7)
		info.SeqLastValue[0] = "9"

		publishProcedureSequenceState(procedureCtx, backSes, &tree.Select{}, proc)

		require.Equal(t, map[uint64]string{8: "8", 9: "9"}, owner.seqCurValues)
		require.Equal(t, "9", owner.GetSeqLastValue())
	})

	t.Run("nested call does not republish stale outer state", func(t *testing.T) {
		owner := newProcedureSequenceTestOwner("4", map[uint64]string{7: "4"})
		backSes := &backSession{feSessionImpl: feSessionImpl{upstream: owner}}
		proc := &process.Process{Base: &process.BaseProcess{}}
		initProcedureSequenceState(procedureCtx, backSes, proc)

		// The nested body publishes through its own process before the outer
		// CALL statement returns.
		owner.seqCurValues[9] = "5"
		*owner.seqLastValue = "5"
		publishProcedureSequenceState(procedureCtx, backSes, &tree.CallStmt{}, proc)

		require.Equal(t, map[uint64]string{7: "4", 9: "5"}, owner.seqCurValues)
		require.Equal(t, "5", owner.GetSeqLastValue())
	})

	t.Run("unrelated background SQL remains untouched", func(t *testing.T) {
		owner := newProcedureSequenceTestOwner("4", map[uint64]string{7: "4"})
		backSes := &backSession{feSessionImpl: feSessionImpl{upstream: owner}}
		proc := &process.Process{Base: &process.BaseProcess{}}

		initProcedureSequenceState(context.Background(), backSes, proc)
		require.Nil(t, proc.GetSessionInfo().SeqCurValues)
		require.Nil(t, proc.GetSessionInfo().SeqAddValues)
		require.Nil(t, proc.GetSessionInfo().SeqLastValue)

		proc.InitSeq()
		proc.GetSessionInfo().SeqAddValues[9] = "9"
		proc.GetSessionInfo().SeqLastValue[0] = "9"
		publishProcedureSequenceState(context.Background(), backSes, &tree.Select{}, proc)
		require.Equal(t, map[uint64]string{7: "4"}, owner.seqCurValues)
		require.Equal(t, "4", owner.GetSeqLastValue())
	})

	t.Run("owners remain isolated", func(t *testing.T) {
		first := newProcedureSequenceTestOwner("1", map[uint64]string{7: "1"})
		second := newProcedureSequenceTestOwner("20", map[uint64]string{7: "20"})
		firstProc := &process.Process{Base: &process.BaseProcess{}}
		secondProc := &process.Process{Base: &process.BaseProcess{}}
		initProcedureSequenceState(procedureCtx, &backSession{feSessionImpl: feSessionImpl{upstream: first}}, firstProc)
		initProcedureSequenceState(procedureCtx, &backSession{feSessionImpl: feSessionImpl{upstream: second}}, secondProc)

		firstProc.GetSessionInfo().SeqAddValues[7] = "2"
		firstProc.GetSessionInfo().SeqLastValue[0] = "2"
		publishProcedureSequenceState(procedureCtx, &backSession{feSessionImpl: feSessionImpl{upstream: first}}, &tree.Select{}, firstProc)

		require.Equal(t, "2", first.GetSeqLastValue())
		require.Equal(t, "20", second.GetSeqLastValue())
		require.Equal(t, map[uint64]string{7: "20"}, second.seqCurValues)
		require.Equal(t, []string{"20"}, secondProc.GetSessionInfo().SeqLastValue)
	})
}

func TestCallerSequenceStateRefreshAfterCall(t *testing.T) {
	owner := newProcedureSequenceTestOwner("5", map[uint64]string{7: "5"})
	proc := &process.Process{Base: &process.BaseProcess{}}
	proc.InitSeq()
	info := proc.GetSessionInfo()
	info.SeqCurValues[7] = "1"
	info.SeqCurValues[8] = "stale current"
	info.SeqAddValues[7] = "4"
	info.SeqDeleteKeys = append(info.SeqDeleteKeys, 7, 8)
	info.SeqLastValue[0] = "4"
	staleObligations := process.NewSequenceObligationSet()
	info.SeqObligations = staleObligations

	refreshCallerSequenceStateAfterCall(owner, proc)

	require.Equal(t, map[uint64]string{7: "5"}, info.SeqCurValues)
	require.Empty(t, info.SeqAddValues)
	require.Empty(t, info.SeqDeleteKeys)
	require.Equal(t, []string{"5"}, info.SeqLastValue)
	require.Same(t, owner.seqObligations, info.SeqObligations)
	require.NotSame(t, staleObligations, info.SeqObligations)

	// The process receives a snapshot, not ownership of the session map.
	info.SeqCurValues[7] = "6"
	require.Equal(t, "5", owner.seqCurValues[7])
}

func TestProcedureExpressionSequenceState(t *testing.T) {
	newInput := func() (*Session, *backSession, *process.Process) {
		owner := newProcedureSequenceTestOwner("2", map[uint64]string{7: "2"})
		backSes := &backSession{feSessionImpl: feSessionImpl{upstream: owner}}
		proc := &process.Process{Base: &process.BaseProcess{}}
		proc.InitSeq()
		info := proc.GetSessionInfo()
		info.SeqCurValues[7] = "1"
		info.SeqAddValues[7] = "1"
		info.SeqLastValue[0] = "1"
		return owner, backSes, proc
	}

	t.Run("success reads fresh state and publishes mutations", func(t *testing.T) {
		owner, backSes, proc := newInput()
		value, err := withProcedureExpressionSequenceState(backSes, proc, func() (interface{}, error) {
			info := proc.GetSessionInfo()
			require.Equal(t, "2", info.SeqCurValues[7])
			require.Empty(t, info.SeqAddValues)
			require.Equal(t, "2", info.SeqLastValue[0])
			info.SeqAddValues[7] = "3"
			info.SeqLastValue[0] = "3"
			return "captured", nil
		})
		require.NoError(t, err)
		require.Equal(t, "captured", value)
		require.Equal(t, map[uint64]string{7: "3"}, owner.seqCurValues)
		require.Equal(t, "3", owner.GetSeqLastValue())
	})

	t.Run("evaluation error does not publish and next evaluation refreshes", func(t *testing.T) {
		owner, backSes, proc := newInput()
		sentinel := errors.New("evaluation failed")
		_, err := withProcedureExpressionSequenceState(backSes, proc, func() (interface{}, error) {
			info := proc.GetSessionInfo()
			info.SeqAddValues[7] = "3"
			info.SeqLastValue[0] = "3"
			return nil, sentinel
		})
		require.ErrorIs(t, err, sentinel)
		require.Equal(t, map[uint64]string{7: "2"}, owner.seqCurValues)
		require.Equal(t, "2", owner.GetSeqLastValue())

		value, err := withProcedureExpressionSequenceState(backSes, proc, func() (interface{}, error) {
			require.Equal(t, "2", proc.GetSessionInfo().SeqLastValue[0])
			require.Empty(t, proc.GetSessionInfo().SeqAddValues)
			return proc.GetSessionInfo().SeqLastValue[0], nil
		})
		require.NoError(t, err)
		require.Equal(t, "2", value)
		require.Equal(t, "2", owner.GetSeqLastValue())
	})
}
