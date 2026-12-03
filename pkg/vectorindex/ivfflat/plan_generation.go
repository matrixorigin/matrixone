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

package ivfflat

import (
	"math"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	searchplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/search"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	ivfflatplan "github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/plugin/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// planSearchGeneration is fully initialized before readers are published. Its
// immutable state is shared; only reference ownership changes during execution.
type planSearchGeneration struct {
	proc         *process.Process
	snapshot     client.TxnOperator
	membership   docfilter.MembershipFilter
	route        []int64
	search       func(*planReader) error
	refs         refs.Count
	parallelism  int32
	completed    atomic.Int32
	outputRows   atomic.Uint64
	prepareStats vectorindex.IvfExecutionDiagnostic
}

func (s *planSearchGeneration) release() {
	if !s.refs.TryRelease() {
		return
	}
	if s.membership != nil {
		s.membership.Free()
		s.membership = nil
	}
	if s.proc.Cancel != nil {
		s.proc.Cancel(nil)
	}
	s.proc, s.snapshot, s.route, s.search = nil, nil, nil, nil
}

// NewPlanReaders creates PRE readers within one logical CN partition, retaining
// its identity for centroid cache keys and persisted-object ownership. No entry reader opens until initialization
// has sealed the shared domain, snapshot, version and centroid route.
func NewPlanReaders(proc *process.Process, spec *plan.IndexSearchScan, req searchplugin.Request, parallelism int) ([]engine.Reader, error) {
	if parallelism <= 0 || int64(parallelism) > int64(^uint32(0)>>1) {
		return nil, moerr.NewInvalidInputNoCtx("invalid local vector parallelism")
	}
	prototypeReader, err := NewPlanReader(proc, spec, req)
	if err != nil {
		return nil, err
	}
	prototype := prototypeReader.(*planReader)
	distributed := req.Identity.PartitionCount > 1
	if proc.Ctx == nil || !req.MembershipFilterRequired || req.Identity.PartitionIndex < 0 ||
		(distributed && req.Identity.PartitionIndex >= req.Identity.PartitionCount) ||
		(!distributed && req.Identity.PartitionIndex != 0) {
		return nil, moerr.NewInvalidInputNoCtx("PRE readers require a valid logical partition and exact domain")
	}
	if err := proc.Ctx.Err(); err != nil {
		return nil, err
	}
	async, err := catalog.IndexParamAsync(spec.Index.IndexAlgoParams)
	if err != nil {
		return nil, err
	}
	multiRound, err := ivfflatplan.MultiRound(spec)
	if err != nil {
		return nil, err
	}
	if (parallelism > 1 || distributed) && (async || multiRound || spec.ScanWork == nil) {
		return nil, moerr.NewInvalidInputNoCtx("vector execution mode does not support local DOP")
	}
	if distributed && (parallelism != 1 || spec.ScanWork.Objects < 2 || spec.ScanWork.Rows <= 0 || math.IsNaN(spec.ScanWork.Rows) || math.IsInf(spec.ScanWork.Rows, 0) || spec.ScanWork.VectorBytesPerRow <= 0 || math.IsNaN(spec.ScanWork.VectorBytesPerRow) || math.IsInf(spec.ScanWork.VectorBytesPerRow, 0) || spec.ScanWork.Blocks <= 0) {
		return nil, moerr.NewInvalidInputNoCtx("distributed PRE requires one reader per logical partition and multiple objects")
	}
	if req.CandidateBudget == 0 || req.MembershipFilter.Rows() == 0 {
		readers := make([]engine.Reader, parallelism)
		for i := range readers {
			readers[i] = &planReader{initialized: true}
		}
		return readers, nil
	}
	keys := req.MembershipFilter
	if err := keys.Visit(proc.Ctx, func(v *vector.Vector) error {
		if v.HasNull() {
			return moerr.NewInvalidInputNoCtx("PRE membership contains NULL")
		}
		return nil
	}); err != nil {
		return nil, err
	}
	pk := spec.SourceTableDef.GetPkey()
	if pk == nil {
		return nil, moerr.NewInvalidInputNoCtx("PRE source has no primary key")
	}
	pos, ok := spec.SourceTableDef.Name2ColIndex[pk.PkeyColName]
	if !ok || pos < 0 || int(pos) >= len(spec.SourceTableDef.Cols) {
		return nil, moerr.NewInvalidInputNoCtx("PRE source primary key column is not available")
	}
	if (parallelism > 1 || distributed) && !docfilter.SupportsBitset(keys.Type()) {
		return nil, moerr.NewInvalidInputNoCtx("local PRE DOP requires an exact integer domain")
	}
	session := &planSearchGeneration{proc: proc.NewContextChildProc(0), snapshot: proc.GetTxnOperator(), parallelism: int32(parallelism)}
	session.refs.Store(1) // construction owns one reference until all readers exist
	defer session.release()
	session.membership, err = newPlanMembership(proc, keys, types.MustTypeFromPlan(spec.SourceTableDef.Cols[pos].Typ))
	if err != nil {
		return nil, err
	}
	if !session.membership.Exact() {
		return nil, moerr.NewInvalidStateNoCtx("PRE membership domain is not exact")
	}
	if snapshot := req.Identity.Snapshot; snapshot != nil && snapshot.TS != nil &&
		(snapshot.TS.LogicalTime != 0 || snapshot.TS.PhysicalTime != 0) && snapshot.TS.Less(session.snapshot.Txn().SnapshotTS) {
		session.snapshot = session.snapshot.CloneSnapshotOp(*snapshot.TS)
	}
	prototype.proc, prototype.generation = session.proc, session
	prototype.scanner.proc, prototype.scanner.generation = session.proc, session
	if err := prototype.prepareSearch(true); err != nil {
		return nil, err
	}
	if prototype.executionStats != nil {
		session.prepareStats = *prototype.executionStats
	}
	readers := make([]engine.Reader, 0, parallelism)
	for i := 0; i < parallelism; i++ {
		child := session.proc.NewContextChildProc(0)
		reader, err := NewPlanReader(child, spec, req)
		if err != nil {
			child.Cancel(err)
			for _, opened := range readers {
				_ = opened.Close()
			}
			return nil, err
		}
		r := reader.(*planReader)
		r.generation, r.ownsContext = session, true
		session.refs.Add(1)
		r.scanner.generation = session
		if distributed {
			r.scanner.ownsInMemory = !req.Identity.IsRemote
		} else {
			r.scanner.partitionCount, r.scanner.partitionIndex = int32(parallelism), int32(i)
			r.scanner.ownsInMemory = i == 0
		}
		if i == 0 && r.executionStats != nil {
			r.executionStats.Merge(session.prepareStats)
		}
		readers = append(readers, r)
	}
	return readers, nil
}

func newPlanMembership(proc *process.Process, keys *keycodec.KeyPayload, pkType types.Type) (docfilter.MembershipFilter, error) {
	admission := docfilter.AdmissionForService(proc.GetService())
	// The planner sends SERIAL(pk) for IVF's bitwise float row identity;
	// entry vectors still expose raw keys for projection and storage filtering.
	// typeswitch:partial NewExactSerialFloatKeys only accepts raw FLOAT and DOUBLE probes.
	if (pkType.Oid == types.T_float32 || pkType.Oid == types.T_float64) && keys.Type().Oid == types.T_varchar {
		return docfilter.NewExactSerialFloatKeys(proc.Ctx, keys, pkType.Oid, admission)
	}
	if !types.MembershipKeyTypeCompatible(keys.Type().Oid, pkType.Oid) {
		return nil, moerr.NewInvalidInputNoCtx("IVF membership key type does not match primary key")
	}
	if docfilter.SupportsBitset(keys.Type()) {
		data, err := docfilter.BuildKeysWithMemoryAdmission(proc.Ctx, keys, admission)
		if err != nil {
			return nil, err
		}
		return docfilter.NewWithMemoryAdmission(data, admission)
	}
	return docfilter.NewExactKeys(proc.Ctx, keys, pkType, admission)
}
