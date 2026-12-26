// Copyright 2021 - 2022 Matrix Origin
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

package hakeeper

import (
	"bytes"
	"strconv"
	"testing"

	"github.com/google/uuid"
	sm "github.com/lni/dragonboat/v4/statemachine"
	"github.com/stretchr/testify/require"

	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

func TestGCReaderAcrossExpiryAndRestart(t *testing.T) {
	machine := NewStateMachine(0, 1).(*stateMachine)
	apply := func(cmd []byte) sm.Result {
		result, err := machine.Update(sm.Entry{Cmd: cmd, Index: machine.state.Index + 1})
		require.NoError(t, err)
		return result
	}
	restart := func() {
		var buf bytes.Buffer
		require.NoError(t, machine.SaveSnapshot(&buf, nil, nil))
		machine = NewStateMachine(0, 2).(*stateMachine)
		require.NoError(t, machine.RecoverFromSnapshot(&buf, nil, nil))
	}
	a := pb.GCReader{CNID: "cn1", Generation: uuid.NewString(), QueryAddress: "a:123"}
	command := func(action pb.GCReaderUpdate_Action, r pb.GCReader) []byte {
		return GetGCReaderUpdateCmd(pb.GCReaderUpdate{Action: action, Reader: r})
	}
	register := command(pb.RegisterGCReader, a)
	ok := sm.Result{Value: 1}
	require.Equal(t, ok, apply(register))
	require.Equal(t, ok, apply(register))
	hb := pb.CNStoreHeartbeat{UUID: a.CNID, GCGeneration: a.Generation, QueryAddress: a.QueryAddress}
	data, err := hb.Marshal()
	require.NoError(t, err)
	heartbeat := GetCNStoreHeartbeatCmd(data)
	apply(heartbeat)
	fence := command(pb.RetireFencedGCReader, a)
	require.NotEmpty(t, apply(fence).Data)
	apply(GetDeleteCNStoreCmd(pb.DeleteCNStore{StoreID: a.CNID}))
	restart()
	details := machine.handleClusterDetailsQuery(Config{})
	require.Empty(t, details.CNStores)
	require.Equal(t, a, details.GCReaders.Readers[a.Generation])
	delete(details.GCReaders.Readers, a.Generation)
	require.Len(t, machine.state.GCReaders.Readers, 1)
	b := a
	b.Generation = uuid.NewString()
	replacement := command(pb.RegisterGCReader, b)
	require.Equal(t, ok, apply(replacement))
	hb.GCGeneration = b.Generation
	data, err = hb.Marshal()
	require.NoError(t, err)
	apply(GetCNStoreHeartbeatCmd(data))
	wrong := a
	wrong.CNID = "other"
	require.NotEmpty(t, apply(command(pb.DrainGCReader, wrong)).Data)
	require.Equal(t, ok, apply(fence))
	require.Equal(t, ok, apply(fence))
	require.Equal(t, ok, apply(command(pb.DrainGCReader, a)))
	restart()
	apply(heartbeat)
	require.Equal(t, sm.Result{}, apply(register))
	require.Equal(t, ok, apply(replacement))
	require.Equal(t, uint64(1), machine.state.GCReaders.Revision)
	require.Equal(t, map[string]pb.GCReader{b.Generation: b}, machine.state.GCReaders.Readers)
	require.Equal(t, ok, apply(command(pb.DrainGCReader, b)))
	restart()
	require.Empty(t, machine.state.GCReaders.Readers)
	require.Equal(t, sm.Result{}, apply(replacement))
}

func TestGCReaderRegistryBound(t *testing.T) {
	s := NewStateMachine(0, 1).(*stateMachine)
	r := pb.GCReader{CNID: "cn", Generation: uuid.NewString(), QueryAddress: "q"}
	send := func(r pb.GCReader) sm.Result {
		return s.handleGCReaderUpdate(GetGCReaderUpdateCmd(pb.GCReaderUpdate{Reader: r, Action: pb.RegisterGCReader}))
	}
	require.NotEmpty(t, send(pb.GCReader{CNID: "cn", QueryAddress: "q"}).Data)
	require.Equal(t, uint64(1), send(r).Value)
	for i := 1; i < maxGCReaders; i++ {
		s.state.GCReaders.Readers[strconv.Itoa(i)] = pb.GCReader{}
	}
	require.Equal(t, uint64(1), send(r).Value)
	r.Generation = uuid.NewString()
	require.NotEmpty(t, send(r).Data)
	require.Len(t, s.state.GCReaders.Readers, maxGCReaders)
}

func TestGCReaderCutoffAcrossRegistrationAndReplay(t *testing.T) {
	s := NewStateMachine(0, 1).(*stateMachine)
	apply := func(u pb.GCReaderUpdate) sm.Result { return s.handleGCReaderUpdate(GetGCReaderUpdateCmd(u)) }
	a := pb.GCReaderUpdate{Action: pb.RegisterGCReader, Reader: pb.GCReader{CNID: "cn", Generation: uuid.NewString(), QueryAddress: "a"}}
	b := a
	b.Reader.Generation = uuid.NewString()
	ok := sm.Result{Value: 1}
	require.Equal(t, ok, apply(a))
	fence := pb.GCReaderUpdate{Action: pb.AdvanceGCRemoteCutoff, RemoteCutoff: timestamp.Timestamp{PhysicalTime: 20}}
	require.Equal(t, ok, apply(fence))
	var buf bytes.Buffer
	require.NoError(t, s.SaveSnapshot(&buf, nil, nil))
	s = NewStateMachine(0, 2).(*stateMachine)
	require.NoError(t, s.RecoverFromSnapshot(&buf, nil, nil))
	require.Equal(t, ok, apply(fence))
	require.Equal(t, sm.Result{}, apply(a)) // duplicate with a stale cutoff
	require.Equal(t, sm.Result{}, apply(b)) // new process racing the advance
	registry := s.gcReaderRegistry()
	require.Equal(t, uint64(1), registry.Revision)
	require.Equal(t, fence.RemoteCutoff, registry.RemoteCutoff)
	b.Revision = registry.Revision
	require.Equal(t, sm.Result{}, apply(b))
	b.RemoteCutoff = registry.RemoteCutoff
	require.Equal(t, ok, apply(b))
	fence.RemoteCutoff = fence.RemoteCutoff.Prev()
	require.Equal(t, ok, apply(fence))
	require.Equal(t, registry.RemoteCutoff, s.gcReaderRegistry().RemoteCutoff)
}
