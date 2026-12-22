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

package ctl

import (
	"context"
	"fmt"

	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	querypb "github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const minFreshnessInterval = time.Second

// handleSetVectorIndexFreshnessInterval overrides the vector/fulltext2 index cache's cross-CN
// freshness (IsStale) sweep cadence on every CN. It is a sys-admin-only knob (mo_ctl is gated to the
// sys account moadmin role by the frontend) intended for tests/ops that need read-your-writes to
// converge fast in multi-CN; the default (~10 min) is unchanged, a value of 0 restores it, and a
// positive value below minFreshnessInterval is rejected.
//
//	mo_ctl("cn", "SetVectorIndexFreshnessInterval", "<duration>")
//
// The parameter is a Go duration ("2s", "1s") or "0" to restore the default. It fans out to
// every CN (mirrors handleSyncCommit) so whichever CN serves the query and whichever hosts the CDC
// consumer both sweep at the new cadence. The change takes effect immediately (the receiving CN
// re-arms its cache ticker); it is process-local and not persisted, so a CN restart reverts.
// At the 1s minimum, each CN checks every second instead of the default every
// ~10 minutes. Each sweep may read metadata for every loaded index, so use this
// override only while the extra freshness is needed.
func handleSetVectorIndexFreshnessInterval(
	proc *process.Process,
	service serviceType,
	parameter string,
	sender requestSender,
) (Result, error) {
	caller := proc.GetTopContext()
	accountID, err := defines.GetAccountId(caller)
	if err != nil {
		return Result{}, err
	}
	if accountID != catalog.System_Account || defines.GetRoleId(caller) != catalog.System_Role {
		return Result{}, moerr.NewInternalError(proc.Ctx, "only sys moadmin may change vector index freshness")
	}
	if service != cn {
		return Result{}, moerr.NewInternalError(proc.Ctx, "SetVectorIndexFreshnessInterval only supports cn")
	}
	d, err := time.ParseDuration(strings.TrimSpace(parameter))
	if err != nil {
		return Result{}, moerr.NewInternalErrorf(proc.Ctx,
			"invalid duration %q (want a Go duration like 2s, or 0 to restore default): %v", parameter, err)
	}
	if d < 0 {
		d = 0
	}
	if d > 0 && d < minFreshnessInterval {
		return Result{}, moerr.NewInternalErrorf(proc.Ctx,
			"freshness interval %v is too small; the minimum is %v (use 0 to restore the default)", d, minFreshnessInterval)
	}

	qt := proc.GetQueryClient()
	mc := clusterservice.GetMOCluster(proc.GetService())
	var addrs []string
	mc.GetCNService(clusterservice.NewSelector(), func(c metadata.CNService) bool {
		if c.QueryAddress != "" {
			addrs = append(addrs, c.QueryAddress)
		}
		return true
	})
	if len(addrs) == 0 {
		return Result{}, moerr.NewInternalError(proc.Ctx,
			"SetVectorIndexFreshnessInterval: no CN with a query address to apply to")
	}

	// Best-effort broadcast: this knob is meant to reach EVERY CN, so apply it wherever the RPC
	// succeeds and report the rest, rather than aborting after a partial rollout. Aborting on the
	// first error would leave CNs at inconsistent cadences AND hard-fail the whole call for a
	// single transiently-unreachable or old-binary CN (one that lacks the handler) -- surprising
	// for an idempotent, non-persisted override. Only a total failure (no CN applied) is an error.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*10)
	defer cancel()
	applied := make([]string, 0, len(addrs))
	failed := make([]string, 0)
	for _, addr := range addrs {
		req := qt.NewRequest(querypb.CmdMethod_SetVectorIndexFreshnessInterval)
		req.SetVectorIndexFreshnessInterval = querypb.SetVectorIndexFreshnessIntervalRequest{IntervalNs: int64(d)}
		resp, err := qt.SendMessage(ctx, addr, req)
		if err != nil {
			failed = append(failed, fmt.Sprintf("%s(%v)", addr, err))
			continue
		}
		applied = append(applied, fmt.Sprintf("%s:%d", addr, resp.SetVectorIndexFreshnessInterval.IntervalNs))
		qt.Release(resp)
	}
	if len(applied) == 0 {
		return Result{}, moerr.NewInternalErrorf(proc.Ctx,
			"SetVectorIndexFreshnessInterval failed on all CNs: %s", strings.Join(failed, "; "))
	}

	data := "applied=[" + strings.Join(applied, ", ") + "]"
	if len(failed) > 0 {
		data += " failed=[" + strings.Join(failed, "; ") + "]"
	}
	return Result{
		Method: SetVectorIndexFreshnessIntervalMethod,
		Data:   data,
	}, nil
}
