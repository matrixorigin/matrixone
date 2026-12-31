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

package tnservice

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	sm "github.com/lni/dragonboat/v4/statemachine"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/stretchr/testify/require"
)

type snapshotMembership struct {
	logservice.TNHAKeeperClient
	pb.ClusterDetails
	err error
}

func (m snapshotMembership) GetClusterDetails(ctx context.Context) (pb.ClusterDetails, error) {
	return m.ClusterDetails, m.err
}

type snapshotClient struct {
	client.QueryClient
	t           *testing.T
	released    int
	replacement bool
}

func (c *snapshotClient) NewRequest(method query.CmdMethod) *query.Request {
	require.Equal(c.t, query.CmdMethod_MinTimestamp, method)
	return &query.Request{}
}
func (c *snapshotClient) Release(*query.Response) { c.released++ }
func (c *snapshotClient) SendMessage(ctx context.Context, address string, req *query.Request) (*query.Response, error) {
	require.Nil(c.t, req.GCCheckpointEnd)
	_, ok := ctx.Deadline()
	require.True(c.t, ok)
	var ts types.TS
	switch address {
	case "reader":
		ts = types.BuildTS(10, 5)
	case "oldest":
		ts = types.BuildTS(10, 2)
	case "idle":
	case "missing":
		return &query.Response{}, nil
	case "invalid":
		ts = types.BuildTS(-1, 0)
	case "failed":
		return nil, context.DeadlineExceeded
	default:
		c.t.Fatalf("unexpected address %q", address)
	}
	id, generation := address, uint64(1)
	if address == "idle" {
		generation = 2
	}
	if address == "reader" && c.replacement {
		generation = 3
		ts = types.TS{}
	}
	return &query.Response{MinTimestampResponse: &query.MinTimestampResponse{CNID: id, CNGeneration: generation, MinTimestamp: ts.ToTimestamp()}}, nil
}
func TestGCMinActiveSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name      string
		addresses []string
		want      types.TS
		releases  int
		fail      bool
	}{
		{"draining reader", []string{"reader", "oldest", "idle"}, types.BuildTS(10, 2), 3, false},
		{"all idle", []string{"idle", "idle"}, types.TS{}, 2, false},
		{"empty membership", nil, types.TS{}, 0, true},
		{"missing address", []string{""}, types.TS{}, 0, true},
		{"partial failure", []string{"reader", "failed"}, types.TS{}, 1, true},
		{"missing response", []string{"missing"}, types.TS{}, 1, true},
		{"invalid timestamp", []string{"invalid"}, types.TS{}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			membership := snapshotMembership{}
			for _, addr := range tc.addresses {
				cn := pb.CNStore{UUID: addr, QueryAddress: addr, ViewMetadataAdmissionGeneration: 1}
				if addr == "idle" {
					cn.ViewMetadataAdmissionGeneration = 2
				}
				if addr == "oldest" {
					cn.WorkState = metadata.WorkState_Draining
				}
				membership.CNStores = append(membership.CNStores, cn)
			}
			cli := &snapshotClient{t: t}
			s := store{hakeeperClient: membership, queryClient: cli}
			got, err := s.minActiveSnapshot(t.Context())
			if tc.fail {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.releases, cli.released)
		})
	}
	s := store{hakeeperClient: snapshotMembership{err: context.Canceled}}
	_, err := s.minActiveSnapshot(t.Context())
	require.ErrorIs(t, err, context.Canceled)
}

// Use real HAKeeper commands and a stateless TN probe. An election, snapshot
// restore, or first GC pass after expiry must not lose the reader.
func TestGCReaderSurvivesMembershipExpiry(t *testing.T) {
	rsm := hakeeper.NewStateMachine(0, 1)
	var index uint64
	apply := func(cmd []byte) {
		t.Helper()
		index++
		_, err := rsm.Update(sm.Entry{Index: index, Cmd: cmd})
		require.NoError(t, err)
	}
	heartbeat := func(id string, generation uint64, drained bool) {
		t.Helper()
		hb := pb.CNStoreHeartbeat{UUID: id, QueryAddress: id, ViewMetadataAdmissionGeneration: generation, RegisterGCReader: !drained, GCReadersDrained: drained}
		data, err := hb.Marshal()
		require.NoError(t, err)
		apply(hakeeper.GetCNStoreHeartbeatCmd(data))
	}
	cli := &snapshotClient{t: t}
	probe := func(want types.TS, fail bool) {
		t.Helper()
		details, err := rsm.Lookup(&hakeeper.ClusterDetailsQuery{})
		require.NoError(t, err)
		data, err := details.(*pb.ClusterDetails).Marshal()
		require.NoError(t, err)
		var membership snapshotMembership
		require.NoError(t, membership.ClusterDetails.Unmarshal(data))
		s := store{hakeeperClient: membership, queryClient: cli}
		got, err := s.minActiveSnapshot(t.Context())
		if fail {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, want, got)
	}
	reader := types.BuildTS(10, 5)
	heartbeat("reader", 1, false)
	heartbeat("idle", 2, false)
	probe(reader, false)
	apply(hakeeper.GetUpdateCommandsCmd(1, []pb.ScheduleCommand{{UUID: "reader", ServiceType: pb.CNService, DeleteCNStore: &pb.DeleteCNStore{StoreID: "reader", DownTime: 1}}}))
	var snapshot bytes.Buffer
	require.NoError(t, rsm.SaveSnapshot(&snapshot, nil, nil))
	rsm = hakeeper.NewStateMachine(0, 2)
	require.NoError(t, rsm.RecoverFromSnapshot(&snapshot, nil, nil))
	probe(reader, false)
	// A new idle process at the same address cannot speak for the old one.
	cli.replacement = true
	heartbeat("reader", 3, false)
	probe(types.TS{}, true)
	// The old process can still report its own drain after losing ownership.
	heartbeat("reader", 1, true)
	probe(types.TS{}, false)
}

func TestLegacy42GCReaderBlocksTNReclamation(t *testing.T) {
	rsm := hakeeper.NewStateMachine(0, 1)
	var index uint64
	apply := func(cmd []byte) sm.Result {
		t.Helper()
		index++
		result, err := rsm.Update(sm.Entry{Index: index, Cmd: cmd})
		require.NoError(t, err)
		return result
	}
	legacy := pb.Legacy42GCReaderUpdate{
		Action: pb.Legacy42RegisterGCReader,
		Reader: pb.Legacy42GCReader{
			CNID: "reader", Generation: "317d2a42-f8f4-4486-b8fd-dbaf07476ee1", QueryAddress: "reader",
		},
	}
	applyLegacy := func() {
		t.Helper()
		data, err := legacy.Marshal()
		require.NoError(t, err)
		cmd := binary.BigEndian.AppendUint32(nil, uint32(pb.Legacy42UpdateGCReader))
		require.Equal(t, sm.Result{Value: 1}, apply(append(cmd, data...)))
	}
	hb := pb.CNStoreHeartbeat{UUID: "reader", QueryAddress: "reader", ViewMetadataAdmissionGeneration: 1, RegisterGCReader: true}
	data, err := hb.Marshal()
	require.NoError(t, err)
	apply(hakeeper.GetCNStoreHeartbeatCmd(data))
	lookup := func() snapshotMembership {
		t.Helper()
		details, err := rsm.Lookup(&hakeeper.ClusterDetailsQuery{})
		require.NoError(t, err)
		data, err := details.(*pb.ClusterDetails).Marshal()
		require.NoError(t, err)
		var membership snapshotMembership
		require.NoError(t, membership.ClusterDetails.Unmarshal(data))
		require.Len(t, membership.CNStores, 1)
		require.Empty(t, membership.RetainedGCReaders)
		return membership
	}
	cli := &snapshotClient{t: t}
	applyLegacy()
	s := store{hakeeperClient: lookup(), queryClient: cli}
	got, err := s.minActiveSnapshot(t.Context())
	require.ErrorContains(t, err, "GC blocked by 1 undrained 4.2-dev CN readers")
	require.ErrorContains(t, err, "restore the complete pre-upgrade backup")
	require.Equal(t, types.TS{}, got)
	require.Zero(t, cli.released)

	legacy.Action = pb.Legacy42DrainGCReader
	applyLegacy()
	s.hakeeperClient = lookup()
	got, err = s.minActiveSnapshot(t.Context())
	require.NoError(t, err)
	require.Equal(t, types.BuildTS(10, 5), got)
	require.Equal(t, 1, cli.released)
}

type pointClient struct {
	snapshotClient
	reports map[string]*query.MinTimestampResponse
	end     types.TS
}

func (c *pointClient) SendMessage(_ context.Context, address string, req *query.Request) (*query.Response, error) {
	require.NotNil(c.t, req.GCCheckpointEnd)
	require.Equal(c.t, c.end, types.TimestampToTS(*req.GCCheckpointEnd))
	report := c.reports[address]
	if report == nil {
		return nil, context.DeadlineExceeded
	}
	return &query.Response{MinTimestampResponse: report}, nil
}

func (c *pointClient) Release(resp *query.Response) {
	c.released++
	clear(resp.MinTimestampResponse.Snapshots)
}

func TestGCAutomaticProbeRequiresCheckpointEnd(t *testing.T) {
	s := store{}
	for _, end := range []types.TS{{}, types.BuildTS(-1, 0)} {
		points, complete, err := s.activeSnapshots(t.Context(), end)
		require.ErrorContains(t, err, "invalid automatic GC checkpoint end")
		require.False(t, complete)
		require.Nil(t, points)
	}
}

func TestGCCollectsSnapshotsAcrossGenerations(t *testing.T) {
	end := types.BuildTS(77, 3)
	a, b := end.Prev().Prev().ToTimestamp(), end.Prev().ToTimestamp()
	current := pb.CNStore{UUID: "cn", ViewMetadataAdmissionGeneration: 2, QueryAddress: "new"}
	retained := pb.CNStore{UUID: "cn", ViewMetadataAdmissionGeneration: 1, QueryAddress: "old"}
	m := snapshotMembership{ClusterDetails: pb.ClusterDetails{
		CNStores: []pb.CNStore{current}, RetainedGCReaders: []pb.CNStore{retained},
	}}
	c := &pointClient{snapshotClient: snapshotClient{t: t}, end: end, reports: map[string]*query.MinTimestampResponse{
		"new": {CNID: "cn", CNGeneration: 2, MinTimestamp: b, SnapshotsComplete: true, Snapshots: []timestamp.Timestamp{end.ToTimestamp(), b}},
		"old": {CNID: "cn", CNGeneration: 1, MinTimestamp: a, SnapshotsComplete: true, Snapshots: []timestamp.Timestamp{b, a}},
	}}
	s := store{hakeeperClient: m, queryClient: c}
	points, complete, err := s.activeSnapshots(t.Context(), end)
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []types.TS{end.Prev().Prev(), end.Prev(), end}, points)
	require.Equal(t, 2, c.released)

	// A complete empty set is valid when every reader is idle or newer.
	c.reports["new"] = &query.MinTimestampResponse{CNID: "cn", CNGeneration: 2, MinTimestamp: end.Next().ToTimestamp(), SnapshotsComplete: true}
	c.reports["old"] = &query.MinTimestampResponse{CNID: "cn", CNGeneration: 1, SnapshotsComplete: true}
	points, complete, err = s.activeSnapshots(t.Context(), end)
	require.NoError(t, err)
	require.True(t, complete)
	require.Empty(t, points)

	// An older peer lacks a completeness proof for any reported minimum.
	c.reports["old"].SnapshotsComplete = false
	for _, minimum := range []timestamp.Timestamp{{}, end.Next().ToTimestamp(), a} {
		c.reports["old"].MinTimestamp = minimum
		points, complete, err = s.activeSnapshots(t.Context(), end)
		require.NoError(t, err)
		require.Falsef(t, complete, "minimum %v", minimum)
		require.Nil(t, points)
	}

	// Deferring on the first generation must not hide a failed second probe.
	c.reports["new"].SnapshotsComplete = false
	c.reports["old"].CNGeneration = 2
	_, _, err = s.activeSnapshots(t.Context(), end)
	require.ErrorContains(t, err, "generation 1")
	delete(c.reports, "old")
	_, _, err = s.activeSnapshots(t.Context(), end)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "cn generation 1 at old")
}

func TestGCRejectsInconsistentSnapshotsAndDefersOnClusterLimit(t *testing.T) {
	end := types.BuildTS(20, 1)
	first := end.Prev().ToTimestamp()
	for _, report := range []query.MinTimestampResponse{
		{MinTimestamp: first, SnapshotsComplete: true},
		{MinTimestamp: first, SnapshotsComplete: true, Snapshots: []timestamp.Timestamp{end.ToTimestamp()}},
		{MinTimestamp: first, SnapshotsComplete: true, Snapshots: []timestamp.Timestamp{first, end.Next().ToTimestamp()}},
		{MinTimestamp: end.ToTimestamp(), SnapshotsComplete: true, Snapshots: []timestamp.Timestamp{first, end.ToTimestamp()}},
		{SnapshotsComplete: true, Snapshots: []timestamp.Timestamp{first}},
		{Snapshots: []timestamp.Timestamp{first}},
		{MinTimestamp: first, SnapshotsComplete: true, Snapshots: make([]timestamp.Timestamp, query.MaxGCSnapshots+1)},
	} {
		readers := gcReaders{end: end}
		require.Error(t, readers.add(t.Context(), &report))
	}
	readers := gcReaders{end: end, points: make([]types.TS, maxClusterSnapshots-1, maxClusterSnapshots)}
	report := &query.MinTimestampResponse{MinTimestamp: first, SnapshotsComplete: true, Snapshots: []timestamp.Timestamp{first}}
	require.NoError(t, readers.add(t.Context(), report))
	require.False(t, readers.deferred)
	require.NoError(t, readers.add(t.Context(), report))
	require.True(t, readers.deferred)
	require.Len(t, readers.points, maxClusterSnapshots)
}
