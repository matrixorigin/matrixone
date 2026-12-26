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

package ctl

import (
	"context"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const gcFenceAttestation = "CONFIRM-PROCESS-AND-STORAGE-FENCED"

// Only a system administrator can attest to out-of-band isolation.
// See docs/design/20261227-gc-reader-protection.md.
func handleGCReaders(proc *process.Process, service serviceType, parameter string, _ requestSender) (Result, error) {
	caller := proc.GetTopContext()
	account, err := defines.GetAccountId(caller)
	role, hasRole := caller.Value(defines.RoleIDKey{}).(uint32)
	if err != nil || account != catalog.System_Account || !hasRole || role != catalog.System_Role {
		return Result{}, moerr.NewInternalError(proc.Ctx, "only sys moadmin may manage GC readers")
	}
	args := strings.Fields(parameter)
	list := len(args) == 1 && args[0] == "list"
	retire := len(args) == 5 && args[0] == "retire-fenced" && args[4] == gcFenceAttestation
	if service != cn || (!list && !retire) {
		return Result{}, moerr.NewInvalidInput(proc.Ctx, "expected CN GC_READERS list or explicit fencing attestation for the exact reader")
	}
	ctx, cancel := context.WithTimeout(proc.Ctx, 10*time.Second)
	defer cancel()
	hk := proc.GetHaKeeper()
	details, err := hk.GetClusterDetails(ctx)
	if err != nil {
		return Result{}, err
	}
	if details.GCReaders == nil {
		return Result{}, moerr.NewNotSupported(ctx, "HAKeeper does not support GC readers")
	}
	if list {
		return Result{Method: GCReadersMethod, Data: details.GCReaders}, nil
	}
	reader, ok := details.GCReaders.Readers[args[2]]
	if !ok || !reader.Valid() || reader.CNID != args[1] || reader.Generation != args[2] || reader.QueryAddress != args[3] {
		return Result{}, moerr.NewInvalidInput(ctx, "unknown GC reader, verify CN ID, generation and query address with list")
	}
	// Even without a route, a live reader may still answer on its old endpoint.
	if err := rejectLiveGCReader(ctx, proc, reader, details.GCReaders); err != nil {
		return Result{}, err
	}
	if err := hk.UpdateGCReader(ctx, pb.GCReaderUpdate{Action: pb.RetireFencedGCReader, Reader: reader}); err != nil {
		return Result{}, err
	}
	return Result{Method: GCReadersMethod, Data: reader}, nil
}

// A probe can veto an operator decision, never establish that a process is
// fenced. A crashed process cannot reply. Only the explicit attestation above
// permits recovery when the old endpoint is unreachable.
func rejectLiveGCReader(ctx context.Context, proc *process.Process, reader pb.GCReader, registry *pb.GCReaderRegistry) error {
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cli := proc.GetQueryClient()
	resp, err := cli.SendMessage(probe, reader.QueryAddress, cli.NewRequest(query.CmdMethod_MinTimestamp))
	if resp != nil {
		defer cli.Release(resp)
	}
	if err != nil {
		return ctx.Err()
	}
	report := resp.GetMinTimestampResponse()
	if report == nil || report.GCGeneration == reader.Generation {
		return moerr.NewInternalError(ctx, "GC reader endpoint is still live, confirm process isolation")
	}
	replacement, ok := registry.Readers[report.GCGeneration]
	if !ok || replacement.CNID != report.CNID || replacement.QueryAddress != reader.QueryAddress {
		return moerr.NewInternalError(ctx, "unidentified GC reader at the old endpoint")
	}
	return ctx.Err()
}
