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
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
)

type snapshotMembership struct {
	logservice.TNHAKeeperClient
	details pb.ClusterDetails
	advance func(pb.GCReaderUpdate) error
	err     error
}

func (m snapshotMembership) GetClusterDetails(context.Context) (pb.ClusterDetails, error) {
	return m.details, m.err
}

func (m *snapshotMembership) UpdateGCReader(_ context.Context, u pb.GCReaderUpdate) error {
	return m.advance(u)
}

type snapshotClient struct {
	client.QueryClient
	t        *testing.T
	reports  map[string]*query.Response
	deadline time.Time
	released int
	fences   int
}

func (c *snapshotClient) NewRequest(method query.CmdMethod) *query.Request {
	require.Equal(c.t, query.CmdMethod_MinTimestamp, method)
	return &query.Request{}
}

func (c *snapshotClient) Release(*query.Response) { c.released++ }

func (c *snapshotClient) SendMessage(ctx context.Context, address string, req *query.Request) (*query.Response, error) {
	deadline, ok := ctx.Deadline()
	require.True(c.t, ok)
	if c.deadline.IsZero() {
		c.deadline = deadline
	}
	require.Equal(c.t, c.deadline, deadline)
	report, ok := c.reports[address]
	if !ok {
		return nil, context.DeadlineExceeded
	}
	if req.GCRemoteFence != nil {
		c.fences++
	}
	if f := req.GCRemoteFence; f != nil && report.GetMinTimestampResponse() != nil {
		require.Equal(c.t, report.MinTimestampResponse.CNID, f.CNID)
		require.Equal(c.t, report.MinTimestampResponse.GCGeneration, f.Generation)
	}
	return report, nil
}

func TestGCMinActiveSnapshot(t *testing.T) {
	cli := &snapshotClient{t: t, reports: make(map[string]*query.Response)}
	hk := &snapshotMembership{}
	s := store{hakeeperClient: hk, queryClient: cli}
	check := func(want types.TS, fail bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		got, err := s.observeGCReaders(ctx)
		require.Zero(t, cli.fences)
		if fail {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, want, got)
		cli.deadline = time.Time{}
	}
	hk.err = context.Canceled
	_, err := s.observeGCReaders(t.Context())
	require.ErrorIs(t, err, context.Canceled)
	_, err = s.minActiveSnapshot(t.Context(), types.BuildTS(5, 0))
	require.ErrorIs(t, err, context.Canceled)
	hk.err = nil
	check(types.TS{}, true)
	readers := map[string]pb.GCReader{}
	hk.details.GCReaders = &pb.GCReaderRegistry{Readers: readers}
	check(types.TS{}, true)
	add := func(addr string, ts types.TS) pb.GCReader {
		r := pb.GCReader{CNID: addr, Generation: uuid.NewString(), QueryAddress: addr}
		readers[r.Generation] = r
		cli.reports[addr] = &query.Response{MinTimestampResponse: &query.MinTimestampResponse{CNID: r.CNID, GCGeneration: r.Generation, MinTimestamp: ts.ToTimestamp()}}
		return r
	}
	live := add("idle", types.TS{})
	check(types.TS{}, true)
	hk.details.CNStores = []pb.CNStore{{UUID: live.CNID, QueryAddress: live.QueryAddress}}
	check(types.TS{}, true)
	hk.details.CNStores[0].GCGeneration = live.Generation
	check(types.TS{}, false)
	require.Equal(t, 1, cli.released)
	peer := add("peer", types.BuildTS(11, 0))
	hk.details.CNStores = append(hk.details.CNStores, pb.CNStore{
		UUID: peer.CNID, QueryAddress: peer.QueryAddress, GCGeneration: peer.Generation,
	})
	check(types.BuildTS(11, 0), false)
	require.Equal(t, 3, cli.released)
	// These two readers left the routing set before the very first probe.
	add("old", types.BuildTS(10, 5))
	oldest := add("oldest", types.BuildTS(10, 2))
	check(types.BuildTS(10, 2), false)
	require.Equal(t, 7, cli.released)
	cli.reports["oldest"].MinTimestampResponse.MinTimestamp = types.TS{}.ToTimestamp()
	check(types.BuildTS(10, 5), false)
	cli.reports["oldest"].MinTimestampResponse.GCGeneration = uuid.NewString()
	check(types.TS{}, true)
	delete(readers, oldest.Generation)
	delete(cli.reports, "old")
	check(types.TS{}, true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = s.observeGCReaders(ctx)
	require.ErrorIs(t, err, context.Canceled)
	_, err = s.minActiveSnapshot(ctx, types.BuildTS(5, 0))
	require.ErrorIs(t, err, context.Canceled)
}

func TestGCReaderRejectsInvalidReply(t *testing.T) {
	r := pb.GCReader{CNID: "cn", Generation: uuid.NewString(), QueryAddress: "query"}
	for name, resp := range map[string]*query.Response{
		"no response":       nil,
		"no report":         {},
		"old peer":          {MinTimestampResponse: &query.MinTimestampResponse{}},
		"other CN":          {MinTimestampResponse: &query.MinTimestampResponse{CNID: "other", GCGeneration: r.Generation}},
		"invalid timestamp": {MinTimestampResponse: &query.MinTimestampResponse{CNID: r.CNID, GCGeneration: r.Generation, MinTimestamp: types.BuildTS(-1, 0).ToTimestamp()}},
	} {
		t.Run(name, func(t *testing.T) {
			cli := &snapshotClient{t: t, reports: map[string]*query.Response{"query": resp}}
			s := store{queryClient: cli}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err := s.readerSnapshot(ctx, r, types.TS{})
			require.Error(t, err)
			if resp != nil {
				require.Equal(t, 1, cli.released)
			}
		})
	}
}

// A remote fragment can be admitted after its coordinator sent the request
// and be the sole remaining reader by the time GC samples that coordinator.
func TestGCReaderHandoffDuringProbe(t *testing.T) {
	a := pb.GCReader{CNID: "a", Generation: uuid.NewString(), QueryAddress: "owner"}
	b := pb.GCReader{CNID: "b", Generation: uuid.NewString(), QueryAddress: "worker"}
	hk := &snapshotMembership{details: pb.ClusterDetails{
		CNStores:  []pb.CNStore{{UUID: a.CNID, GCGeneration: a.Generation, QueryAddress: a.QueryAddress}},
		GCReaders: &pb.GCReaderRegistry{Readers: map[string]pb.GCReader{a.Generation: a}},
	}}
	end := types.BuildTS(4, 1)
	ts := end.ToTimestamp()
	owner := &query.MinTimestampResponse{CNID: a.CNID, GCGeneration: a.Generation, MinTimestamp: ts}
	worker := &query.MinTimestampResponse{CNID: b.CNID, GCGeneration: b.Generation, MinTimestamp: ts}
	cli := &snapshotClient{t: t, reports: map[string]*query.Response{
		"owner": {MinTimestampResponse: owner}, "worker": {MinTimestampResponse: worker},
	}}
	s := store{hakeeperClient: hk, queryClient: cli}
	probe := func() (types.TS, error) {
		cli.deadline = time.Time{}
		return s.minActiveSnapshot(t.Context(), end)
	}
	// The owner blocks the first pass. No advance is permitted.
	min, err := probe()
	require.NoError(t, err)
	require.Equal(t, end, min)
	owner.MinTimestamp = types.TS{}.ToTimestamp()
	hk.advance = func(pb.GCReaderUpdate) error { return context.DeadlineExceeded }
	_, err = probe()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	hk.advance = func(u pb.GCReaderUpdate) error {
		require.Equal(t, pb.AdvanceGCRemoteCutoff, u.Action)
		require.Equal(t, ts, u.RemoteCutoff)
		// A new generation appeared after the first authoritative read.
		hk.details.GCReaders = &pb.GCReaderRegistry{Revision: 1, RemoteCutoff: ts, Readers: map[string]pb.GCReader{a.Generation: a, b.Generation: b}}
		owner.AppliedRemoteCutoff = &ts
		worker.AppliedRemoteCutoff = &ts
		return nil
	}
	min, err = probe()
	require.NoError(t, err)
	require.Equal(t, end, min)
	hk.advance = nil // Reuse the committed cutoff without another write.
	worker.MinTimestamp = types.TS{}.ToTimestamp()
	worker.AppliedRemoteCutoff = nil
	_, err = probe()
	require.ErrorContains(t, err, "did not confirm")
	worker.AppliedRemoteCutoff = &ts
	min, err = probe()
	require.NoError(t, err)
	require.True(t, min.IsEmpty())
}
