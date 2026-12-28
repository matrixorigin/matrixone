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
	"github.com/matrixorigin/matrixone/pkg/pb/query"
)

// minActiveSnapshot returns an empty timestamp only when every CN reports
// no active snapshots. Include draining CNs, which may still serve readers.
func (s *store) minActiveSnapshot(ctx context.Context) (types.TS, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	details, err := s.hakeeperClient.GetClusterDetails(ctx)
	if err != nil {
		return types.TS{}, err
	}
	if details.Legacy42GCReaderCount != 0 {
		return types.TS{}, moerr.NewInternalErrorf(ctx,
			"GC blocked by %d undrained 4.2-dev CN readers: restore the complete pre-upgrade backup, restart the source version, and drain or verify and fence the remaining readers before retrying the stopped upgrade",
			details.Legacy42GCReaderCount)
	}
	if len(details.CNStores) == 0 {
		return types.TS{}, moerr.NewInternalError(ctx, "cannot establish GC snapshot minimum without CN membership")
	}
	var minTS types.TS
	// Expired or superseded processes can still be streaming. HAKeeper
	// retains them outside the routing list until a generation-specific drain.
	for _, cn := range append(details.CNStores, details.RetainedGCReaders...) {
		if err := ctx.Err(); err != nil {
			return types.TS{}, err
		}
		if cn.QueryAddress == "" || cn.UUID == "" || cn.ViewMetadataAdmissionGeneration == 0 {
			return types.TS{}, moerr.NewInternalErrorf(ctx, "incomplete GC reader identity for CN %q", cn.UUID)
		}
		req := s.queryClient.NewRequest(query.CmdMethod_MinTimestamp)
		resp, err := s.queryClient.SendMessage(ctx, cn.QueryAddress, req)
		if err != nil {
			return types.TS{}, err
		}
		if resp == nil || resp.MinTimestampResponse == nil {
			if resp != nil {
				s.queryClient.Release(resp)
			}
			return types.TS{}, moerr.NewInternalErrorf(ctx, "missing GC snapshot response from CN %s", cn.UUID)
		}
		report := *resp.MinTimestampResponse
		s.queryClient.Release(resp)
		if report.CNID != cn.UUID || report.CNGeneration != cn.ViewMetadataAdmissionGeneration {
			return types.TS{}, moerr.NewInternalErrorf(ctx, "GC expected CN %s generation %d, got %s generation %d", cn.UUID, cn.ViewMetadataAdmissionGeneration, report.CNID, report.CNGeneration)
		}
		ts := types.TimestampToTS(report.MinTimestamp)
		if !ts.Valid() {
			return types.TS{}, moerr.NewInternalErrorf(ctx, "invalid GC snapshot from CN %s", cn.UUID)
		}
		if !ts.IsEmpty() && (minTS.IsEmpty() || ts.LT(&minTS)) {
			minTS = ts
		}
	}
	return minTS, ctx.Err()
}
