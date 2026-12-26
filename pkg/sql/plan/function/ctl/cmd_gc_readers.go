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
	"regexp"
	"strings"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const gcFenceAttestation = "CONFIRM-PROCESS-AND-STORAGE-FENCED"

var offlineFenceID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`)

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
	retire := (len(args) == 5 || len(args) == 6) && args[0] == "retire-fenced" && args[4] == gcFenceAttestation
	if service != cn || (!list && !retire) {
		return Result{}, moerr.NewInvalidInput(proc.Ctx, "expected CN GC_READERS list or explicit fencing attestation for the exact reader")
	}
	var evidence string
	if len(args) == 6 {
		var ok bool
		evidence, ok = strings.CutPrefix(args[5], "offline-fence=")
		if !ok || !offlineFenceID.MatchString(evidence) {
			return Result{}, moerr.NewInvalidInput(proc.Ctx, "expected offline-fence=<external isolation record ID>")
		}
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
	// A permanently decommissioned address needs a separate isolation
	// record. It cannot override a live reply or a canceled command.
	probeErr := checkGCReaderReplacement(ctx, proc, reader, details.GCReaders)
	switch {
	case ctx.Err() != nil:
		err = ctx.Err()
	case probeErr != nil && (evidence == "" || !morpc.IsConnectionError(probeErr)):
		err = probeErr
	default:
		// Check the authorizing statement as well as the pipeline RPC
		// context before committing this irreversible operation.
		if err = proc.GetQueryContextError(); err == nil {
			err = hk.UpdateGCReader(ctx, pb.GCReaderUpdate{Action: pb.RetireFencedGCReader, Reader: reader})
		}
	}
	logutil.Warn("fenced GC reader retirement", zap.Uint32("user", defines.GetUserId(caller)),
		zap.String("cn", reader.CNID), zap.String("generation", reader.Generation),
		zap.String("address", reader.QueryAddress), zap.String("offline-fence", evidence),
		zap.NamedError("probe-error", probeErr), zap.Bool("confirmed", err == nil), zap.Error(err))
	if err != nil {
		return Result{}, err
	}
	return Result{Method: GCReadersMethod, Data: reader}, nil
}

// A live process can still answer even after it disappeared from routing.
func checkGCReaderReplacement(ctx context.Context, proc *process.Process, reader pb.GCReader, registry *pb.GCReaderRegistry) error {
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cli := proc.GetQueryClient()
	resp, err := cli.SendMessage(probe, reader.QueryAddress, cli.NewRequest(query.CmdMethod_MinTimestamp))
	if resp != nil {
		defer cli.Release(resp)
	}
	if err != nil {
		if resp != nil {
			return moerr.NewInternalError(ctx, "ambiguous GC reader reply")
		}
		return err
	}
	report := resp.GetMinTimestampResponse()
	if report == nil {
		return moerr.NewInternalError(ctx, "missing GC reader reply")
	}
	if report.GCGeneration == reader.Generation {
		return moerr.NewInternalError(ctx, "GC reader endpoint is still live, confirm process isolation")
	}
	replacement, ok := registry.Readers[report.GCGeneration]
	if !ok || !replacement.Valid() || replacement.Generation != report.GCGeneration ||
		replacement.CNID != report.CNID || replacement.QueryAddress != reader.QueryAddress {
		return moerr.NewInternalError(ctx, "unidentified GC reader at the old endpoint")
	}
	return nil
}
