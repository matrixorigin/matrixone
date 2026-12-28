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

package hakeeper

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"testing"

	sm "github.com/lni/dragonboat/v4/statemachine"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"

	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

func applyLegacy42TestCommand(t *testing.T, s *stateMachine, cmd []byte) sm.Result {
	t.Helper()
	result, err := s.Update(sm.Entry{Index: s.state.Index + 1, Cmd: cmd})
	require.NoError(t, err)
	return result
}

func TestLegacy42GCReaderReplay(t *testing.T) {
	// Captured from 4.2-dev dc95d6fd2c: two CNs register, then drain.
	commands := []string{
		"000000190801125d0a2464643164636362342d346433632d343166382d623438322d353235316463376134316266122433313764326134322d663866342d343438362d623866642d6462616630373437366565311a0f3132372e302e302e313a31383130322200",
		"000000190801125d0a2464643164636362352d346433632d343166382d623438322d353235316463376134316266122464326439613735352d333835302d343538622d393862632d3637306462353162303735341a0f3132372e302e302e313a31383230322200",
		"000000190802125d0a2464643164636362352d346433632d343166382d623438322d353235316463376134316266122464326439613735352d333835302d343538622d393862632d3637306462353162303735341a0f3132372e302e302e313a31383230322200",
		"000000190802125d0a2464643164636362342d346433632d343166382d623438322d353235316463376134316266122433313764326134322d663866342d343438362d623866642d6462616630373437366565311a0f3132372e302e302e313a31383130322200",
	}
	// The second capture has two registrations at revision 2 and a later drain tail.
	restarted := []string{
		"000000190801125d0a2464643164636362342d346433632d343166382d623438322d353235316463376134316266122433383463326462622d333862392d343063352d613638622d3430616439396336393162351a0f3132372e302e302e313a313831303218022200",
		"000000190801125d0a2464643164636362352d346433632d343166382d623438322d353235316463376134316266122439316337353838622d343934392d343334392d616663662d3639306263353662373266381a0f3132372e302e302e313a313832303218022200",
		"000000190802125d0a2464643164636362342d346433632d343166382d623438322d353235316463376134316266122433383463326462622d333862392d343063352d613638622d3430616439396336393162351a0f3132372e302e302e313a31383130322200",
		"000000190802125d0a2464643164636362352d346433632d343166382d623438322d353235316463376134316266122439316337353838622d343934392d343334392d616663662d3639306263353662373266381a0f3132372e302e302e313a31383230322200",
	}
	// Fields 23 (TN WAL assignments) and 51 (GC registry) from an actual snapshot.
	snapshot := "ba010a080112060882801010549a03940208021285010a2439316337353838622d343934392d343334392d616663662d363930626335366237326638125d0a2464643164636362352d346433632d343166382d623438322d353235316463376134316266122439316337353838622d343934392d343334392d616663662d3639306263353662373266381a0f3132372e302e302e313a31383230321285010a2433383463326462622d333862392d343063352d613638622d343061643939633639316235125d0a2464643164636362342d346433632d343166382d623438322d353235316463376134316266122433383463326462622d333862392d343063352d613638622d3430616439396336393162351a0f3132372e302e302e313a31383130321a00"
	replay := func(t *testing.T, s *stateMachine, log []string, counts []uint32) {
		t.Helper()
		for i, encoded := range log {
			cmd, err := hex.DecodeString(encoded)
			require.NoError(t, err)
			require.Equal(t, sm.Result{Value: 1}, applyLegacy42TestCommand(t, s, cmd))
			require.Equal(t, counts[i], s.handleClusterDetailsQuery(Config{}).Legacy42GCReaderCount)
		}
	}
	full := NewStateMachine(0, 1).(*stateMachine)
	replay(t, full, commands, []uint32{1, 2, 1, 0})
	replay(t, full, restarted[:2], []uint32{1, 2})

	prefix, err := hex.DecodeString(snapshot)
	require.NoError(t, err)
	restored := NewStateMachine(0, 2).(*stateMachine)
	require.NoError(t, restored.RecoverFromSnapshot(bytes.NewReader(prefix), nil, nil))
	require.False(t, restored.state.CommandDeliveryEnabled)
	require.Equal(t, full.state.Legacy42GCReaders, restored.state.Legacy42GCReaders)

	for _, s := range []*stateMachine{full, restored} {
		replay(t, s, restarted[2:], []uint32{1, 0})
		replay(t, s, restarted[2:], []uint32{0, 0})
		require.Equal(t, uint64(4), s.state.Legacy42GCReaders.Revision)
	}
	require.Equal(t, full.state.Legacy42GCReaders, restored.state.Legacy42GCReaders)

	// Check every log boundary using target snapshots, including when the
	// prefix ends with live readers after a restart.
	log := slices.Concat(commands, restarted)
	counts := []uint32{1, 2, 1, 0, 1, 2, 1, 0}
	for cut := 0; cut <= len(log); cut++ {
		s := NewStateMachine(0, 1).(*stateMachine)
		replay(t, s, log[:cut], counts[:cut])
		var saved bytes.Buffer
		require.NoError(t, s.SaveSnapshot(&saved, nil, nil))
		s = NewStateMachine(0, 2).(*stateMachine)
		require.NoError(t, s.RecoverFromSnapshot(&saved, nil, nil))
		replay(t, s, log[cut:], counts[cut:])
		require.Equal(t, full.state.Legacy42GCReaders.Revision, s.state.Legacy42GCReaders.Revision)
		require.Equal(t, full.state.Legacy42GCReaders.RemoteCutoff, s.state.Legacy42GCReaders.RemoteCutoff)
		require.Empty(t, s.state.Legacy42GCReaders.Readers)
	}
}

func TestLegacy42GCReaderReplayRules(t *testing.T) {
	s := NewStateMachine(0, 1).(*stateMachine)
	const (
		generation    = "317d2a42-f8f4-4486-b8fd-dbaf07476ee1"
		newGeneration = "d2d9a755-3850-458b-98bc-670db51b0754"
	)
	reader := pb.Legacy42GCReader{CNID: "cn", Generation: generation, QueryAddress: "localhost:18102"}
	advance := pb.Legacy42GCReaderUpdate{Action: pb.Legacy42AdvanceGCRemoteCutoff,
		RemoteCutoff: timestamp.Timestamp{PhysicalTime: 17, LogicalTime: 2}}
	register := pb.Legacy42GCReaderUpdate{Action: pb.Legacy42RegisterGCReader, Reader: reader}
	fence := pb.Legacy42GCReaderUpdate{Action: pb.Legacy42RetireFencedGCReader, Reader: reader}
	apply := func(update pb.Legacy42GCReaderUpdate) sm.Result {
		t.Helper()
		data, err := update.Marshal()
		require.NoError(t, err)
		cmd := make([]byte, headerSize, headerSize+len(data))
		binaryEnc.PutUint32(cmd, uint32(pb.Legacy42UpdateGCReader))
		return applyLegacy42TestCommand(t, s, append(cmd, data...))
	}
	heartbeat := func(legacyGeneration string, mainGeneration uint64) {
		t.Helper()
		hb := pb.CNStoreHeartbeat{UUID: reader.CNID, QueryAddress: reader.QueryAddress,
			Legacy42GCGeneration: legacyGeneration, ViewMetadataAdmissionGeneration: mainGeneration,
			RegisterGCReader: mainGeneration != 0}
		data, err := hb.Marshal()
		require.NoError(t, err)
		applyLegacy42TestCommand(t, s, GetCNStoreHeartbeatCmd(data))
	}
	restart := func() {
		t.Helper()
		var data bytes.Buffer
		require.NoError(t, s.SaveSnapshot(&data, nil, nil))
		s = NewStateMachine(0, 1).(*stateMachine)
		require.NoError(t, s.RecoverFromSnapshot(&data, nil, nil))
	}

	ok := sm.Result{Value: 1}
	require.Equal(t, "invalid GC remote cutoff", string(apply(advance).Data))
	require.Equal(t, ok, apply(register))
	require.Equal(t, ok, apply(register))
	other := register
	other.Reader.QueryAddress = "localhost:18202"
	require.Equal(t, "GC reader identity mismatch", string(apply(other).Data))
	other.Reader.Generation = "invalid"
	require.Equal(t, "invalid GC reader identity", string(apply(other).Data))

	heartbeat(generation, 0)
	restart()
	require.Equal(t, generation, s.state.CNState.Stores["cn"].Legacy42GCGeneration)
	require.Equal(t, "cannot fence a current CN, wait for routing removal", string(apply(fence).Data))
	heartbeat("", 0)
	require.Equal(t, "cannot fence a current CN, wait for routing removal", string(apply(fence).Data))

	stale := advance
	stale.Revision = 1
	require.Empty(t, apply(stale))
	invalid := advance
	invalid.RemoteCutoff.PhysicalTime = -1
	require.Equal(t, "invalid GC remote cutoff", string(apply(invalid).Data))
	require.Equal(t, ok, apply(advance))
	require.Equal(t, ok, apply(advance))
	require.Empty(t, apply(register))
	restart()
	require.Equal(t, advance.RemoteCutoff, s.state.Legacy42GCReaders.RemoteCutoff)
	require.Empty(t, apply(register))
	register.RemoteCutoff = advance.RemoteCutoff
	require.Equal(t, ok, apply(register)) // Duplicate with a stale revision and the current cutoff.
	register.Reader.Generation = newGeneration
	require.Empty(t, apply(register))

	heartbeat(newGeneration, 0)
	require.Equal(t, ok, apply(fence))
	require.Equal(t, ok, apply(fence))
	require.Equal(t, uint64(2), s.state.Legacy42GCReaders.Revision)
	register.Revision = 2
	require.Equal(t, ok, apply(register))
	applyLegacy42TestCommand(t, s, GetDeleteCNStoreCmd(pb.DeleteCNStore{StoreID: "cn", DownTime: 1}))
	require.Equal(t, uint32(1), s.handleClusterDetailsQuery(Config{}).Legacy42GCReaderCount)
	heartbeat("", 3)
	require.Equal(t, uint32(1), s.handleClusterDetailsQuery(Config{}).Legacy42GCReaderCount)
	require.Len(t, s.state.GCReaders, 1)

	fence.Reader.Generation = newGeneration
	fence.Action = pb.Legacy42DrainGCReader
	require.Equal(t, ok, apply(fence))
	require.Zero(t, s.handleClusterDetailsQuery(Config{}).Legacy42GCReaderCount)
	require.Len(t, s.state.GCReaders, 1)
	require.Equal(t, uint64(3), s.state.Legacy42GCReaders.Revision)

	register.Revision = 3
	require.Equal(t, ok, apply(register))
	s.state.Legacy42GCReaders.Revision = math.MaxUint64
	require.Equal(t, "GC reader registry revision exhausted", string(apply(fence).Data))
	advance.Revision = math.MaxUint64
	advance.RemoteCutoff.LogicalTime++
	require.Equal(t, "GC reader registry revision exhausted", string(apply(advance).Data))
	require.Equal(t, uint32(1), s.handleClusterDetailsQuery(Config{}).Legacy42GCReaderCount)
	require.Equal(t, uint64(math.MaxUint64), s.state.Legacy42GCReaders.Revision)

	register.Action = pb.Legacy42UnknownGCReaderAction
	require.Equal(t, "unknown GC reader action", string(apply(register).Data))
	require.Equal(t, "invalid GC reader command", string(applyLegacy42TestCommand(t, s, []byte{0, 0, 0, 25, 0x0a, 0x7f}).Data))
	require.Panics(t, func() { applyLegacy42TestCommand(t, s, []byte{0, 0, 0, 26}) })
}

func TestLegacy42GCReaderRegistryFull(t *testing.T) {
	s := NewStateMachine(0, 1).(*stateMachine)
	registry := &pb.Legacy42GCReaderRegistry{Readers: make(map[string]pb.Legacy42GCReader, maxLegacy42GCReaders)}
	for i := 0; i < maxLegacy42GCReaders; i++ {
		generation := fmt.Sprintf("317d2a42-f8f4-4486-b8fd-%012x", i)
		registry.Readers[generation] = pb.Legacy42GCReader{CNID: "cn", Generation: generation, QueryAddress: "address"}
	}
	s.state.Legacy42GCReaders = registry
	reader := pb.Legacy42GCReader{CNID: "cn", Generation: "317d2a42-f8f4-4486-b8fd-dbaf07476ee1", QueryAddress: "address"}
	data, err := (&pb.Legacy42GCReaderUpdate{Action: pb.Legacy42RegisterGCReader, Reader: reader}).Marshal()
	require.NoError(t, err)
	require.Equal(t, "GC reader registry full, inspect unconfirmed CN exits",
		string(applyLegacy42TestCommand(t, s, append([]byte{0, 0, 0, 25}, data...)).Data))
	require.Len(t, registry.Readers, maxLegacy42GCReaders)
	require.Zero(t, registry.Revision)
}

func TestLegacy42HAKeeperSnapshotValidation(t *testing.T) {
	state := pb.NewRSMState()
	state.Index = 17
	raw, err := state.Marshal()
	require.NoError(t, err)
	// shard 1 -> replica 2 at Raft index 3
	assignment := []byte{0xba, 0x01, 0x08, 0x08, 0x01, 0x12, 0x04, 0x08, 0x02, 0x10, 0x03}
	compatible := append(bytes.Clone(raw), assignment...)
	decoded, err := unmarshalHAKeeperSnapshot(compatible)
	require.NoError(t, err)
	require.Equal(t, state.Index, decoded.Index)
	require.False(t, decoded.CommandDeliveryEnabled)

	state.CommandDeliveryEnabled = true
	main, err := state.Marshal()
	require.NoError(t, err)
	decoded, err = unmarshalHAKeeperSnapshot(main)
	require.NoError(t, err)
	require.True(t, decoded.CommandDeliveryEnabled)

	state.PersistedExpressionRequiredProtocolVersion = 1
	withFloor, err := state.Marshal()
	require.NoError(t, err)
	state.Legacy42GCReaders = &pb.Legacy42GCReaderRegistry{
		Readers: map[string]pb.Legacy42GCReader{"invalid": {Generation: "invalid"}},
	}
	invalidReader, err := state.Marshal()
	require.NoError(t, err)
	for name, data := range map[string][]byte{
		"mixed-field-23":  append(bytes.Clone(main), assignment...),
		"main-only-field": append(bytes.Clone(withFloor), assignment...),
		"truncated-map":   append(bytes.Clone(raw), assignment[:len(assignment)-1]...),
		"malformed-map":   append(bytes.Clone(raw), 0xba, 0x01, 0x02, 0x08, 0x01),
		"wrong-wire-type": protowire.AppendFixed32(protowire.AppendTag(bytes.Clone(raw), 23, protowire.Fixed32Type), 1),
		"corrupt-field":   append(bytes.Clone(compatible), 0x0a, 0x7f),
		"invalid-reader":  invalidReader,
		"moh2-legacy-map": append(bytes.Clone(hakeeperSnapshotMagicV2), compatible...),
		"moh3-legacy-map": marshalSnapshotEnvelopeFixture(t, 1, 0, compatible),
	} {
		t.Run(name, func(t *testing.T) {
			s := NewStateMachine(0, 1).(*stateMachine)
			s.state.Index = 42
			require.Error(t, s.RecoverFromSnapshot(bytes.NewReader(data), nil, nil))
			require.Equal(t, uint64(42), s.state.Index)
			require.Nil(t, s.state.Legacy42GCReaders)
		})
	}
}
