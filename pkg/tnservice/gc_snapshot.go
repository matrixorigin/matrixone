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
	"errors"
	"slices"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
)

// minActiveSnapshot returns an empty timestamp only when every CN reports
// no active snapshots. Include draining CNs, which may still serve readers.
func (s *store) minActiveSnapshot(ctx context.Context) (types.TS, error) {
	var readers gcReaders
	if err := s.collectGCReaders(ctx, &readers); err != nil {
		return types.TS{}, err
	}
	return readers.minimum, nil
}

const maxClusterSnapshots = 65536

type gcReaders struct {
	end      types.TS
	minimum  types.TS
	points   []types.TS
	deferred bool
}

// A false result means the caller must defer the entire window. A missing
// reader is an error even if some other reader already requires deferral.
func (s *store) activeSnapshots(ctx context.Context, end types.TS) ([]types.TS, bool, error) {
	// An empty bound selects the manual, minimum-only protocol.
	if end.IsEmpty() || !end.Valid() {
		return nil, false, moerr.NewInternalError(ctx, "invalid automatic GC checkpoint end")
	}
	readers := gcReaders{end: end}
	if err := s.collectGCReaders(ctx, &readers); err != nil {
		return nil, false, err
	}
	if readers.deferred {
		return nil, false, nil
	}
	slices.SortFunc(readers.points, func(a, b types.TS) int { return a.Compare(&b) })
	return slices.Compact(readers.points), true, nil
}

func (s *store) collectGCReaders(ctx context.Context, readers *gcReaders) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	details, err := s.hakeeperClient.GetClusterDetails(ctx)
	if err != nil {
		return err
	}
	if details.Legacy42GCReaderCount != 0 {
		return moerr.NewInternalErrorf(ctx,
			"GC blocked by %d undrained 4.2-dev CN readers: restore the complete pre-upgrade backup, restart the source version, and drain or verify and fence the remaining readers before retrying the stopped upgrade",
			details.Legacy42GCReaderCount)
	}
	if len(details.CNStores) == 0 {
		return moerr.NewInternalError(ctx, "cannot establish GC snapshot minimum without CN membership")
	}
	// Expired or superseded processes can still be streaming. HAKeeper
	// retains them outside the routing list until a generation-specific drain.
	for _, cn := range append(details.CNStores, details.RetainedGCReaders...) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if cn.QueryAddress == "" || cn.UUID == "" || cn.ViewMetadataAdmissionGeneration == 0 {
			return moerr.NewInternalErrorf(ctx, "incomplete GC reader identity for CN %q", cn.UUID)
		}
		if err := s.probeGCReader(ctx, cn, readers); err != nil {
			return errors.Join(moerr.NewInternalErrorf(ctx, "GC probe of CN %s generation %d at %s failed",
				cn.UUID, cn.ViewMetadataAdmissionGeneration, cn.QueryAddress), err)
		}
	}
	return ctx.Err()
}

func (s *store) probeGCReader(ctx context.Context, cn pb.CNStore, readers *gcReaders) error {
	req := s.queryClient.NewRequest(query.CmdMethod_MinTimestamp)
	if !readers.end.IsEmpty() {
		end := readers.end.ToTimestamp()
		req.GCCheckpointEnd = &end
	}
	resp, err := s.queryClient.SendMessage(ctx, cn.QueryAddress, req)
	if err != nil {
		return err
	}
	if resp != nil {
		defer s.queryClient.Release(resp)
	}
	if resp == nil || resp.MinTimestampResponse == nil {
		return moerr.NewInternalErrorf(ctx, "missing GC snapshot response from CN %s", cn.UUID)
	}
	report := resp.MinTimestampResponse
	if report.CNID != cn.UUID || report.CNGeneration != cn.ViewMetadataAdmissionGeneration {
		return moerr.NewInternalErrorf(ctx, "GC expected CN %s generation %d, got %s generation %d", cn.UUID, cn.ViewMetadataAdmissionGeneration, report.CNID, report.CNGeneration)
	}
	return readers.add(ctx, report)
}

func (r *gcReaders) add(ctx context.Context, report *query.MinTimestampResponse) error {
	ts := types.TimestampToTS(report.MinTimestamp)
	if !ts.Valid() {
		return moerr.NewInternalErrorf(ctx, "invalid GC snapshot from CN %s", report.CNID)
	}
	if !ts.IsEmpty() && (r.minimum.IsEmpty() || ts.LT(&r.minimum)) {
		r.minimum = ts
	}
	if r.end.IsEmpty() {
		return nil // Manual GC asks only for the minimum.
	}
	if !report.SnapshotsComplete {
		if len(report.Snapshots) != 0 {
			return moerr.NewInternalError(ctx, "partial GC snapshot report")
		}
		// A minimum-only CN cannot attest to queued or superseded views
		// or logtail progress, even when its active minimum is empty or new.
		// Keep probing the remaining generations for identity and RPC errors.
		r.deferred = true
		return nil
	}
	if len(report.Snapshots) > query.MaxGCSnapshots {
		return moerr.NewInternalError(ctx, "oversized GC snapshot report")
	}
	if len(r.points)+len(report.Snapshots) > maxClusterSnapshots {
		r.deferred = true
	}
	affected := !ts.IsEmpty() && ts.LE(&r.end)
	foundMin := false
	for _, snapshot := range report.Snapshots {
		point := types.TimestampToTS(snapshot)
		if !affected || point.LT(&ts) || point.GT(&r.end) {
			return moerr.NewInternalError(ctx, "inconsistent GC snapshot bounds")
		}
		foundMin = foundMin || point == ts
		if !r.deferred {
			r.points = append(r.points, point)
		}
	}
	if affected && !foundMin {
		return moerr.NewInternalError(ctx, "missing GC minimum in complete snapshot report")
	}
	return nil
}
