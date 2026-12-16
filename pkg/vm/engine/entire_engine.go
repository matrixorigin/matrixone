// Copyright 2021 Matrix Origin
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

package engine

import (
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

func (e *EntireEngine) New(ctx context.Context, op client.TxnOperator) error {
	return e.Engine.New(ctx, op)
}

func (e *EntireEngine) LatestLogtailAppliedTime() timestamp.Timestamp {
	return e.Engine.LatestLogtailAppliedTime()
}

func (e *EntireEngine) LatestLogtailAdmissionTime(ctx context.Context) (timestamp.Timestamp, error) {
	watermark, ok := e.Engine.(LogtailAdmissionWatermark)
	if !ok {
		return timestamp.Timestamp{}, moerr.NewNotSupported(ctx, "logtail admission watermark")
	}
	return watermark.LatestLogtailAdmissionTime(ctx)
}

func (e *EntireEngine) AcquireLogtailReadBarrier(
	ctx context.Context,
) (timestamp.Timestamp, error) {
	barrier, ok := e.Engine.(LogtailReadBarrier)
	if !ok {
		return timestamp.Timestamp{}, moerr.NewNotSupported(
			ctx, "logtail read barrier")
	}
	return barrier.AcquireLogtailReadBarrier(ctx)
}

func (e *EntireEngine) Delete(ctx context.Context, databaseName string, op client.TxnOperator) error {
	return e.Engine.Delete(ctx, databaseName, op)
}

func (e *EntireEngine) Create(ctx context.Context, databaseName string, op client.TxnOperator) error {
	return e.Engine.Create(ctx, databaseName, op)
}

func (e *EntireEngine) Databases(ctx context.Context, op client.TxnOperator) (databaseNames []string, err error) {
	return e.Engine.Databases(ctx, op)
}

func (e *EntireEngine) Database(ctx context.Context, databaseName string, op client.TxnOperator) (Database, error) {

	return e.Engine.Database(ctx, databaseName, op)
}

func (e *EntireEngine) Nodes(
	isInternal bool, tenant string, username string, cnLabel map[string]string) (cnNodes Nodes, err error,
) {
	return e.Engine.Nodes(isInternal, tenant, username, cnLabel)
}

func (e *EntireEngine) Hints() Hints {
	return e.Engine.Hints()
}

func (e *EntireEngine) BuildBlockReaders(
	ctx context.Context,
	proc any,
	ts timestamp.Timestamp,
	expr *plan.Expr,
	def *plan.TableDef,
	relData RelData,
	num int,
	filterHint ...FilterHint) ([]Reader, error) {
	return e.Engine.BuildBlockReaders(ctx, proc, ts, expr, def, relData, num, filterHint...)
}

func (e *EntireEngine) GetNameById(ctx context.Context, op client.TxnOperator, tableId uint64) (dbName string, tblName string, err error) {
	return e.Engine.GetNameById(ctx, op, tableId)
}

func (e *EntireEngine) GetRelationById(ctx context.Context, op client.TxnOperator, tableId uint64) (dbName string, tblName string, rel Relation, err error) {
	return e.Engine.GetRelationById(ctx, op, tableId)
}

func (e *EntireEngine) AllocateIDByKey(ctx context.Context, key string) (uint64, error) {
	return e.Engine.AllocateIDByKey(ctx, key)
}

func (e *EntireEngine) TryToSubscribeTable(ctx context.Context, accId, dbID, tbID uint64, dbName, tblName string) error {
	return e.Engine.TryToSubscribeTable(ctx, accId, dbID, tbID, dbName, tblName)
}

func (e *EntireEngine) UnsubscribeTable(ctx context.Context, accId, dbID, tbID uint64) error {
	return e.Engine.UnsubscribeTable(ctx, accId, dbID, tbID)
}

func (e *EntireEngine) PrefetchTableMeta(ctx context.Context, key pb.StatsInfoKey) bool {
	return e.Engine.PrefetchTableMeta(ctx, key)
}

func (e *EntireEngine) Stats(ctx context.Context, key pb.StatsInfoKey, sync bool) *pb.StatsInfo {
	return e.Engine.Stats(ctx, key, sync)
}

func (e *EntireEngine) GetMessageCenter() any {
	return e.Engine.GetMessageCenter()
}

func (e *EntireEngine) GetService() string {
	return e.Engine.GetService()
}

func (e *EntireEngine) ReadTableContentVersions(ctx context.Context, snapshot timestamp.Timestamp, dependencies []TableContentDependency, versions []TableContentVersion) bool {
	reader, ok := e.Engine.(TableContentReader)
	return ok && reader.ReadTableContentVersions(ctx, snapshot, dependencies, versions)
}

// UnwrapEntireEngine returns the storage engine behind any session wrappers.
func UnwrapEntireEngine(storage Engine) Engine {
	for {
		entire, ok := storage.(*EntireEngine)
		if !ok {
			return storage
		}
		if entire == nil {
			return nil
		}
		storage = entire.Engine
	}
}

// CommittedReadFrontier orders a local read after completed remote writes.
// The HLC upper-bound fallback is the same rolling-upgrade mechanism used for
// the role-grant graph when a TN does not support an ordered logtail barrier.
func CommittedReadFrontier(ctx context.Context, service string, storage Engine) (timestamp.Timestamp, error) {
	if err := ctx.Err(); err != nil {
		return timestamp.Timestamp{}, context.Cause(ctx)
	}
	if storage == nil {
		return timestamp.Timestamp{}, moerr.NewInternalError(ctx, "missing storage engine for committed read")
	}
	barrier, peerAvailable := UnwrapEntireEngine(storage).(PeerLogtailReadBarrier)
	if peerAvailable {
		frontier, supported, err := barrier.AcquirePeerLogtailReadBarrier(ctx)
		if err != nil {
			return timestamp.Timestamp{}, err
		}
		if supported && frontier.IsEmpty() {
			return timestamp.Timestamp{}, moerr.NewInternalError(ctx, "empty committed read frontier")
		}
		if supported {
			return frontier, nil
		}
	}
	rt := moruntime.ServiceRuntime(service)
	if rt == nil || rt.Clock() == nil || rt.Clock().MaxOffset() < 0 {
		return timestamp.Timestamp{}, moerr.NewInternalError(ctx, "invalid transaction clock for committed read")
	}
	if !peerAvailable {
		if value, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion); ok {
			if version, valid := value.(int64); valid && version >= defines.MORPCVersion11 {
				return timestamp.Timestamp{}, moerr.NewInternalError(ctx, "committed read peer barrier is unavailable")
			}
		}
	}
	_, upper := rt.Clock().Now()
	if upper.PhysicalTime < 0 || upper.PhysicalTime == math.MaxInt64 {
		return timestamp.Timestamp{}, moerr.NewInternalError(ctx, "committed read timestamp overflow")
	}
	return timestamp.Timestamp{PhysicalTime: upper.PhysicalTime + 1}, nil
}
