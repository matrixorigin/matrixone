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
	"math"

	"github.com/google/uuid"

	sm "github.com/lni/dragonboat/v4/statemachine"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

// Never evict a process to make room. An unconfirmed exit can still be reading.
const maxLegacy42GCReaders = 4096

// Replay command 25 with its original CAS and retry semantics.
// Heartbeat expiry, ordinary route deletion and UUID reuse never retire a reader.
func (s *stateMachine) handleLegacy42GCReaderUpdate(cmd []byte) sm.Result {
	var update pb.Legacy42GCReaderUpdate
	if err := update.Unmarshal(cmd[headerSize:]); err != nil {
		return sm.Result{Data: []byte("invalid GC reader command")}
	}
	if update.Action == pb.Legacy42AdvanceGCRemoteCutoff {
		return s.advanceLegacy42GCRemoteCutoff(update)
	}
	reader := update.Reader
	if !validLegacy42GCReader(reader) {
		return sm.Result{Data: []byte("invalid GC reader identity")}
	}
	r := s.state.Legacy42GCReaders
	prev, found := r.GetReaders()[reader.Generation]
	if found && (prev.CNID != reader.CNID || prev.QueryAddress != reader.QueryAddress || prev.Generation != reader.Generation) {
		return sm.Result{Data: []byte("GC reader identity mismatch")}
	}
	ok := sm.Result{Value: 1}
	switch update.Action {
	case pb.Legacy42RegisterGCReader:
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
		if len(r.GetReaders()) >= maxLegacy42GCReaders {
			return sm.Result{Data: []byte("GC reader registry full, inspect unconfirmed CN exits")}
		}
		if r == nil {
			r = &pb.Legacy42GCReaderRegistry{}
			s.state.Legacy42GCReaders = r
		}
		if r.Readers == nil {
			r.Readers = make(map[string]pb.Legacy42GCReader)
		}
		r.Readers[reader.Generation] = reader
	case pb.Legacy42RetireFencedGCReader, pb.Legacy42DrainGCReader:
		if !found {
			return ok
		}
		if update.Action == pb.Legacy42RetireFencedGCReader {
			// Check the current routing generation inside the same Raft command.
			if cn, ok := s.state.CNState.Stores[reader.CNID]; ok && (cn.Legacy42GCGeneration == "" || cn.Legacy42GCGeneration == reader.Generation) {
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
func (s *stateMachine) advanceLegacy42GCRemoteCutoff(update pb.Legacy42GCReaderUpdate) sm.Result {
	r := s.state.Legacy42GCReaders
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

// Match the 4.2-dev identity checks when replaying registration or fencing.
func validLegacy42GCReader(r pb.Legacy42GCReader) bool {
	id, err := uuid.Parse(r.Generation)
	return err == nil && id != uuid.Nil && id.String() == r.Generation &&
		len(r.CNID) > 0 && len(r.CNID) <= 256 && len(r.QueryAddress) > 0 && len(r.QueryAddress) <= 512
}

func validateLegacy42GCReaderRegistry(registry *pb.Legacy42GCReaderRegistry) error {
	if registry == nil {
		return nil
	}
	if len(registry.Readers) > maxLegacy42GCReaders || registry.RemoteCutoff.PhysicalTime < 0 {
		return moerr.NewInvalidInputNoCtx("invalid 4.2-dev GC reader registry")
	}
	for generation, reader := range registry.Readers {
		if generation != reader.Generation || !validLegacy42GCReader(reader) {
			return moerr.NewInvalidInputNoCtx("invalid 4.2-dev GC reader identity in snapshot")
		}
	}
	return nil
}
