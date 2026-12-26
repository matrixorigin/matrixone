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
	"maps"
	"math"

	sm "github.com/lni/dragonboat/v4/statemachine"

	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

// Never evict a process to make room. An unconfirmed exit can still be reading.
const maxGCReaders = 4096

func GetGCReaderUpdateCmd(update pb.GCReaderUpdate) []byte {
	cmd := make([]byte, headerSize+update.ProtoSize())
	binaryEnc.PutUint32(cmd, uint32(pb.UpdateGCReader))
	if _, err := update.MarshalTo(cmd[headerSize:]); err != nil {
		panic(err)
	}
	return cmd
}

// Always return an explicit capability, including after loading an old snapshot.
func (s *stateMachine) gcReaderRegistry() *pb.GCReaderRegistry {
	r := s.state.GCReaders
	return &pb.GCReaderRegistry{
		Revision:     r.GetRevision(),
		Readers:      maps.Clone(r.GetReaders()),
		RemoteCutoff: r.GetRemoteCutoff(),
	}
}

// A zero result with no error asks the registering CN to re-read the registry.
// Heartbeat expiry, ordinary route deletion and UUID reuse never retire a reader.
func (s *stateMachine) handleGCReaderUpdate(cmd []byte) sm.Result {
	var update pb.GCReaderUpdate
	if err := update.Unmarshal(cmd[headerSize:]); err != nil {
		return sm.Result{Data: []byte("invalid GC reader command")}
	}
	if update.Action == pb.AdvanceGCRemoteCutoff {
		return s.advanceGCRemoteCutoff(update)
	}
	reader := update.Reader
	if !reader.Valid() {
		return sm.Result{Data: []byte("invalid GC reader identity")}
	}
	r := s.state.GCReaders
	prev, found := r.GetReaders()[reader.Generation]
	if found && (prev.CNID != reader.CNID || prev.QueryAddress != reader.QueryAddress || prev.Generation != reader.Generation) {
		return sm.Result{Data: []byte("GC reader identity mismatch")}
	}
	ok := sm.Result{Value: 1}
	switch update.Action {
	case pb.RegisterGCReader:
		// A retry after a lost ACK may already be in the map. It must
		// still learn a newer cutoff before it can start taking work.
		if !r.GetRemoteCutoff().Equal(update.RemoteCutoff) {
			return sm.Result{}
		}
		if found {
			return ok
		}
		if update.Revision != r.GetRevision() {
			return sm.Result{}
		}
		if len(r.GetReaders()) >= maxGCReaders {
			return sm.Result{Data: []byte("GC reader registry full, inspect unconfirmed CN exits")}
		}
		if r == nil {
			r = &pb.GCReaderRegistry{}
			s.state.GCReaders = r
		}
		if r.Readers == nil {
			r.Readers = make(map[string]pb.GCReader)
		}
		r.Readers[reader.Generation] = reader
	case pb.RetireFencedGCReader, pb.DrainGCReader:
		if !found {
			return ok
		}
		if update.Action == pb.RetireFencedGCReader {
			// Check the current routing generation inside the same Raft command.
			if cn, ok := s.state.CNState.Stores[reader.CNID]; ok && (cn.GCGeneration == "" || cn.GCGeneration == reader.Generation) {
				return sm.Result{Data: []byte("cannot fence a current CN, wait for routing removal")}
			}
		}
		if r.Revision == math.MaxUint64 {
			return sm.Result{Data: []byte("GC reader registry revision exhausted")}
		}
		delete(r.Readers, reader.Generation)
		r.Revision++
	default:
		return sm.Result{Data: []byte("unknown GC reader action")}
	}
	return ok
}

// A CN admitted before this command is covered by TN's final sweep. A later
// admission has to install this cutoff before serving even a delayed RPC.
func (s *stateMachine) advanceGCRemoteCutoff(update pb.GCReaderUpdate) sm.Result {
	r := s.state.GCReaders
	if len(r.GetReaders()) == 0 || update.RemoteCutoff.IsEmpty() || update.RemoteCutoff.PhysicalTime < 0 {
		return sm.Result{Data: []byte("invalid GC remote cutoff")}
	}
	if r.RemoteCutoff.GreaterEq(update.RemoteCutoff) {
		return sm.Result{Value: 1}
	}
	if r.Revision != update.Revision {
		return sm.Result{}
	}
	if r.Revision == math.MaxUint64 {
		return sm.Result{Data: []byte("GC reader registry revision exhausted")}
	}
	r.RemoteCutoff = update.RemoteCutoff
	r.Revision++
	return sm.Result{Value: 1}
}
