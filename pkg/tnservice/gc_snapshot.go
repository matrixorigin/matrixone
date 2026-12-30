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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
)

// observeGCReaders only selects a target for a manual checkpoint request.
// Never advance the remote cutoff here. Only minActiveSnapshot can fence
// readers, using the actual global checkpoint selected for deletion.
func (s *store) observeGCReaders(ctx context.Context) (types.TS, error) {
	if s.hakeeperClient == nil || s.queryClient == nil {
		return types.TS{}, moerr.NewInternalError(ctx, "missing GC reader client")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	details, err := s.hakeeperClient.GetClusterDetails(ctx)
	if err != nil {
		return types.TS{}, err
	}
	return s.probeGCReaders(ctx, details, types.TS{})
}

// minActiveSnapshot uses one deadline for the authoritative read and every
// process probe. A route can expire while its CN still reads shared storage.
func (s *store) minActiveSnapshot(ctx context.Context, end types.TS) (types.TS, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	details, err := s.hakeeperClient.GetClusterDetails(ctx)
	if err != nil {
		return types.TS{}, err
	}
	if end.IsEmpty() || !end.Valid() {
		return types.TS{}, moerr.NewInternalError(ctx, "invalid GC checkpoint end")
	}
	cutoff := end.ToTimestamp()
	if details.GCReaders.GetRemoteCutoff().Less(cutoff) {
		// Do not fence a remote dispatch while the originating transaction
		// can still need it. The first pass only observes readers.
		minTS, err := s.probeGCReaders(ctx, details, types.TS{})
		if err != nil || (!minTS.IsEmpty() && minTS.LE(&end)) {
			return minTS, err
		}
		if err = s.hakeeperClient.UpdateGCReader(ctx, pb.GCReaderUpdate{
			Action: pb.AdvanceGCRemoteCutoff, Revision: details.GCReaders.Revision, RemoteCutoff: cutoff,
		}); err != nil {
			return types.TS{}, err
		}
		// An existing worker may have acquired its pin after the first
		// probe, then outlived a canceled coordinator. Include new CNs.
		details, err = s.hakeeperClient.GetClusterDetails(ctx)
		if err != nil {
			return types.TS{}, err
		}
		if details.GCReaders.GetRemoteCutoff().Less(cutoff) {
			return types.TS{}, moerr.NewInternalError(ctx, "unconfirmed GC remote cutoff")
		}
	}
	return s.probeGCReaders(ctx, details, end)
}

func (s *store) probeGCReaders(ctx context.Context, details pb.ClusterDetails, end types.TS) (types.TS, error) {
	readers := details.GCReaders.GetReaders()
	if len(readers) == 0 || len(details.CNStores) == 0 {
		return types.TS{}, moerr.NewInternalError(ctx, "cannot establish GC reader membership")
	}
	for _, cn := range details.CNStores {
		r, ok := readers[cn.GCGeneration]
		if !ok || r.CNID != cn.UUID || r.QueryAddress != cn.QueryAddress {
			return types.TS{}, moerr.NewInternalErrorf(ctx, "unregistered GC reader for CN %q", cn.UUID)
		}
	}
	var minTS types.TS
	for generation, r := range readers {
		if !r.Valid() || r.Generation != generation {
			return types.TS{}, moerr.NewInternalErrorf(ctx, "invalid GC reader for CN %q", r.CNID)
		}
		ts, err := s.readerSnapshot(ctx, r, end)
		if err != nil {
			return types.TS{}, err
		}
		if !ts.IsEmpty() && (minTS.IsEmpty() || ts.LT(&minTS)) {
			minTS = ts
		}
	}
	return minTS, ctx.Err()
}

func (s *store) readerSnapshot(ctx context.Context, r pb.GCReader, end types.TS) (types.TS, error) {
	if err := ctx.Err(); err != nil {
		return types.TS{}, err
	}
	req := s.queryClient.NewRequest(query.CmdMethod_MinTimestamp)
	if !end.IsEmpty() {
		req.GCRemoteFence = &query.GCRemoteFence{CNID: r.CNID, Generation: r.Generation, Cutoff: end.ToTimestamp()}
	}
	resp, err := s.queryClient.SendMessage(ctx, r.QueryAddress, req)
	if resp != nil {
		defer s.queryClient.Release(resp)
	}
	if err != nil {
		return types.TS{}, err
	}
	report := resp.GetMinTimestampResponse()
	if report == nil || report.CNID != r.CNID || report.GCGeneration != r.Generation {
		return types.TS{}, moerr.NewInternalErrorf(ctx, "unconfirmed GC reader for CN %s generation %s at %s", r.CNID, r.Generation, r.QueryAddress)
	}
	if !end.IsEmpty() && (report.AppliedRemoteCutoff == nil || report.AppliedRemoteCutoff.Less(end.ToTimestamp())) {
		return types.TS{}, moerr.NewInternalErrorf(ctx, "CN %s did not confirm GC remote cutoff", r.CNID)
	}
	ts := types.TimestampToTS(report.MinTimestamp)
	if !ts.Valid() {
		return types.TS{}, moerr.NewInternalErrorf(ctx, "invalid GC snapshot from CN %s", r.CNID)
	}
	return ts, nil
}
