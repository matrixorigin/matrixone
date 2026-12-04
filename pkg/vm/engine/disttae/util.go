// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"sync"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
)

func LinearSearchOffsetByValFactory(pk *vector.Vector) func(*vector.Vector) []int64 {
	mp := make(map[any]bool)
	switch pk.GetType().Oid {
	case types.T_bool:
		vs := vector.MustFixedColNoTypeCheck[bool](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_bit:
		vs := vector.MustFixedColNoTypeCheck[uint64](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_int8:
		vs := vector.MustFixedColNoTypeCheck[int8](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_int16:
		vs := vector.MustFixedColNoTypeCheck[int16](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_int32:
		vs := vector.MustFixedColNoTypeCheck[int32](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_int64:
		vs := vector.MustFixedColNoTypeCheck[int64](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_uint8:
		vs := vector.MustFixedColNoTypeCheck[uint8](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_uint16:
		vs := vector.MustFixedColNoTypeCheck[uint16](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_uint32:
		vs := vector.MustFixedColNoTypeCheck[uint32](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_uint64:
		vs := vector.MustFixedColNoTypeCheck[uint64](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_decimal64:
		vs := vector.MustFixedColNoTypeCheck[types.Decimal64](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_decimal128:
		vs := vector.MustFixedColNoTypeCheck[types.Decimal128](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_uuid:
		vs := vector.MustFixedColNoTypeCheck[types.Uuid](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_float32:
		vs := vector.MustFixedColNoTypeCheck[float32](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_float64:
		vs := vector.MustFixedColNoTypeCheck[float64](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_date:
		vs := vector.MustFixedColNoTypeCheck[types.Date](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_timestamp:
		vs := vector.MustFixedColNoTypeCheck[types.Timestamp](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_time:
		vs := vector.MustFixedColNoTypeCheck[types.Time](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_datetime:
		vs := vector.MustFixedColNoTypeCheck[types.Datetime](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_enum:
		vs := vector.MustFixedColNoTypeCheck[types.Enum](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_year:
		vs := vector.MustFixedColNoTypeCheck[types.MoYear](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_TS:
		vs := vector.MustFixedColNoTypeCheck[types.TS](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_Rowid:
		vs := vector.MustFixedColNoTypeCheck[types.Rowid](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_Blockid:
		vs := vector.MustFixedColNoTypeCheck[types.Blockid](pk)
		for _, v := range vs {
			mp[v] = true
		}
	case types.T_char, types.T_varchar, types.T_json,
		types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
		if pk.IsConst() {
			for i := 0; i < pk.Length(); i++ {
				v := pk.UnsafeGetStringAt(i)
				mp[v] = true
			}
		} else {
			vs := vector.MustFixedColNoTypeCheck[types.Varlena](pk)
			area := pk.GetArea()
			for i := 0; i < len(vs); i++ {
				v := vs[i].UnsafeGetString(area)
				mp[v] = true
			}
		}
	case types.T_array_float32:
		for i := 0; i < pk.Length(); i++ {
			v := types.ArrayToString[float32](vector.GetArrayAt[float32](pk, i))
			mp[v] = true
		}
	case types.T_array_float64:
		for i := 0; i < pk.Length(); i++ {
			v := types.ArrayToString[float64](vector.GetArrayAt[float64](pk, i))
			mp[v] = true
		}
	case types.T_array_bf16:
		for i := 0; i < pk.Length(); i++ {
			v := types.ArrayToString[types.BF16](vector.GetArrayAt[types.BF16](pk, i))
			mp[v] = true
		}
	case types.T_array_float16:
		for i := 0; i < pk.Length(); i++ {
			v := types.ArrayToString[types.Float16](vector.GetArrayAt[types.Float16](pk, i))
			mp[v] = true
		}
	case types.T_array_int8:
		for i := 0; i < pk.Length(); i++ {
			v := types.ArrayToString[int8](vector.GetArrayAt[int8](pk, i))
			mp[v] = true
		}
	case types.T_array_uint8:
		for i := 0; i < pk.Length(); i++ {
			v := types.ArrayToString[uint8](vector.GetArrayAt[uint8](pk, i))
			mp[v] = true
		}
	default:
		panic(moerr.NewInternalErrorNoCtxf("%s not supported", pk.GetType().String()))
	}

	return func(vec *vector.Vector) []int64 {
		var sels []int64
		switch vec.GetType().Oid {
		case types.T_bool:
			vs := vector.MustFixedColNoTypeCheck[bool](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_bit:
			vs := vector.MustFixedColNoTypeCheck[uint64](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_int8:
			vs := vector.MustFixedColNoTypeCheck[int8](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_int16:
			vs := vector.MustFixedColNoTypeCheck[int16](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_int32:
			vs := vector.MustFixedColNoTypeCheck[int32](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_int64:
			vs := vector.MustFixedColNoTypeCheck[int64](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_uint8:
			vs := vector.MustFixedColNoTypeCheck[uint8](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_uint16:
			vs := vector.MustFixedColNoTypeCheck[uint16](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_uint32:
			vs := vector.MustFixedColNoTypeCheck[uint32](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_uint64:
			vs := vector.MustFixedColNoTypeCheck[uint64](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_decimal64:
			vs := vector.MustFixedColNoTypeCheck[types.Decimal64](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_decimal128:
			vs := vector.MustFixedColNoTypeCheck[types.Decimal128](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_uuid:
			vs := vector.MustFixedColNoTypeCheck[types.Uuid](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_float32:
			vs := vector.MustFixedColNoTypeCheck[float32](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_float64:
			vs := vector.MustFixedColNoTypeCheck[float64](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_date:
			vs := vector.MustFixedColNoTypeCheck[types.Date](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_timestamp:
			vs := vector.MustFixedColNoTypeCheck[types.Timestamp](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_time:
			vs := vector.MustFixedColNoTypeCheck[types.Time](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_datetime:
			vs := vector.MustFixedColNoTypeCheck[types.Datetime](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_enum:
			vs := vector.MustFixedColNoTypeCheck[types.Enum](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_year:
			vs := vector.MustFixedColNoTypeCheck[types.MoYear](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_TS:
			vs := vector.MustFixedColNoTypeCheck[types.TS](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_Rowid:
			vs := vector.MustFixedColNoTypeCheck[types.Rowid](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_Blockid:
			vs := vector.MustFixedColNoTypeCheck[types.Blockid](vec)
			for i, v := range vs {
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_char, types.T_varchar, types.T_json,
			types.T_binary, types.T_varbinary, types.T_blob, types.T_text, types.T_datalink:
			if vec.IsConst() {
				for i := 0; i < vec.Length(); i++ {
					v := vec.UnsafeGetStringAt(i)
					if mp[v] {
						sels = append(sels, int64(i))
					}
				}
			} else {
				vs := vector.MustFixedColNoTypeCheck[types.Varlena](vec)
				area := vec.GetArea()
				for i := 0; i < len(vs); i++ {
					v := vs[i].UnsafeGetString(area)
					if mp[v] {
						sels = append(sels, int64(i))
					}
				}
			}
		case types.T_array_float32:
			for i := 0; i < vec.Length(); i++ {
				v := types.ArrayToString[float32](vector.GetArrayAt[float32](vec, i))
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_array_float64:
			for i := 0; i < vec.Length(); i++ {
				v := types.ArrayToString[float64](vector.GetArrayAt[float64](vec, i))
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_array_bf16:
			for i := 0; i < vec.Length(); i++ {
				v := types.ArrayToString[types.BF16](vector.GetArrayAt[types.BF16](vec, i))
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_array_float16:
			for i := 0; i < vec.Length(); i++ {
				v := types.ArrayToString[types.Float16](vector.GetArrayAt[types.Float16](vec, i))
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_array_int8:
			for i := 0; i < vec.Length(); i++ {
				v := types.ArrayToString[int8](vector.GetArrayAt[int8](vec, i))
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		case types.T_array_uint8:
			for i := 0; i < vec.Length(); i++ {
				v := types.ArrayToString[uint8](vector.GetArrayAt[uint8](vec, i))
				if mp[v] {
					sels = append(sels, int64(i))
				}
			}
		default:
			panic(moerr.NewInternalErrorNoCtxf("%s not supported", vec.GetType().String()))
		}
		return sels
	}
}

// ListTnService gets all tn service in the cluster
func ListTnService(
	service string,
	appendFn func(service *metadata.TNService),
) {
	mc := clusterservice.GetMOCluster(service)
	mc.GetTNService(clusterservice.NewSelector(), func(tn metadata.TNService) bool {
		if appendFn != nil {
			appendFn(&tn)
		}
		return true
	})
}

func ForeachCommittedObjects(
	createObjs map[objectio.ObjectNameShort]struct{},
	delObjs map[objectio.ObjectNameShort]struct{},
	p *logtailreplay.PartitionState,
	onObj func(info objectio.ObjectEntry) error) (err error) {
	for obj := range createObjs {
		if objInfo, ok := p.GetObject(obj); ok {
			if err = onObj(objInfo); err != nil {
				return
			}
		}
	}
	for obj := range delObjs {
		if objInfo, ok := p.GetObject(obj); ok {
			if err = onObj(objInfo); err != nil {
				return
			}
		}
	}
	return nil

}

func ForeachTombstoneObject(
	ts types.TS,
	onTombstone func(tombstone objectio.ObjectEntry) (next bool, err error),
	pState *logtailreplay.PartitionState,
) error {
	iter, err := pState.NewObjectsIter(ts, true, true)
	if err != nil {
		return err
	}
	defer iter.Close()

	for iter.Next() {
		obj := iter.Entry()
		if next, err := onTombstone(obj); !next || err != nil {
			return err
		}
	}

	return nil
}

func ForeachSnapshotObjects(
	ts timestamp.Timestamp,
	onObject func(obj objectio.ObjectEntry, isCommitted bool) error,
	tableSnapshot *logtailreplay.PartitionState,
	extraCommitted []objectio.ObjectStats,
	uncommitted ...objectio.ObjectStats,
) (err error) {
	// process all uncommitted objects first
	for _, obj := range uncommitted {
		info := objectio.ObjectEntry{
			ObjectStats: obj,
		}
		if err = onObject(info, false); err != nil {
			return
		}
	}
	// process all uncommitted objects first
	for _, obj := range extraCommitted {
		info := objectio.ObjectEntry{
			ObjectStats: obj,
		}
		if err = onObject(info, true); err != nil {
			return
		}
	}

	// process all committed objects
	if tableSnapshot == nil {
		return
	}

	iter, err := tableSnapshot.NewObjectsIter(types.TimestampToTS(ts), true, false)
	if err != nil {
		return
	}
	defer iter.Close()
	for iter.Next() {
		obj := iter.Entry()
		if err = onObject(obj, true); err != nil {
			return
		}
	}
	return
}

func ConstructObjStatsByLoadObjMeta(
	ctx context.Context,
	metaLoc objectio.Location,
	fs fileservice.FileService,
) (stats objectio.ObjectStats, dataMeta objectio.ObjectDataMeta, err error) {

	// 1. load object meta
	var meta objectio.ObjectMeta
	if meta, err = objectio.FastLoadObjectMeta(ctx, &metaLoc, false, fs); err != nil {
		logutil.Error("fast load object meta failed when split object stats. ", zap.Error(err))
		return
	}
	dataMeta = meta.MustDataMeta()

	// 2. construct an object stats
	objectio.SetObjectStatsObjectName(&stats, metaLoc.Name())
	objectio.SetObjectStatsExtent(&stats, metaLoc.Extent())
	objectio.SetObjectStatsBlkCnt(&stats, dataMeta.BlockCount())

	sortKeyIdx := dataMeta.BlockHeader().SortKey()
	objectio.SetObjectStatsSortKeyZoneMap(&stats, dataMeta.MustGetColumn(sortKeyIdx).ZoneMap())

	totalRows := uint32(0)
	for idx := uint32(0); idx < dataMeta.BlockCount(); idx++ {
		totalRows += dataMeta.GetBlockMeta(idx).GetRows()
	}

	objectio.SetObjectStatsRowCnt(&stats, totalRows)

	return
}

// txnIsValid
// if the workspace is nil or txnOp is aborted, it returns error
func txnIsValid(txnOp client.TxnOperator) (*Transaction, error) {
	if txnOp == nil {
		return nil, moerr.NewInternalErrorNoCtx("txnOp is nil")
	}
	ws := txnOp.GetWorkspace()
	if ws == nil {
		return nil, moerr.NewInternalErrorNoCtx("txn workspace is nil")
	}
	var wsTxn *Transaction
	var ok bool
	if wsTxn, ok = ws.(*Transaction); ok {
		if wsTxn == nil {
			return nil, moerr.NewTxnClosedNoCtx(txnOp.Txn().ID)
		}
		if wsTxn.removed {
			logutil.Error("txn is removed", zap.String("id", hex.EncodeToString(txnOp.Txn().ID)), zap.String("status", txnOp.Status().String()))
			return nil, moerr.NewTxnClosedNoCtx(txnOp.Txn().ID)
		}
	}
	//if it is not the Transaction instance, only check the txnOp
	if txnOp.Status() == txn.TxnStatus_Aborted {
		return nil, moerr.NewTxnClosedNoCtx(txnOp.Txn().ID)
	}
	return wsTxn, nil
}

func CheckTxnIsValid(txnOp client.TxnOperator) (err error) {
	_, err = txnIsValid(txnOp)
	return err
}

// concurrentTask is the task that runs in the concurrent executor.
type concurrentTask func() error

// ConcurrentExecutor is an interface that runs tasks concurrently.
type ConcurrentExecutor interface {
	// AppendTask append the concurrent task to the exuecutor.
	AppendTask(concurrentTask)
	// Run starts receive task to execute.
	Run(context.Context)
	// GetConcurrency returns the concurrency of this executor.
	GetConcurrency() int
}

type concurrentExecutor struct {
	// concurrency is the concurrency to run the tasks at the same time.
	concurrency int
	// task contains all the tasks needed to run.
	tasks   chan concurrentTask
	workers sync.WaitGroup
}

func newConcurrentExecutor(concurrency int) *concurrentExecutor {
	return &concurrentExecutor{
		concurrency: concurrency,
		tasks:       make(chan concurrentTask, 2048),
	}
}

// AppendTask implements the ConcurrentExecutor interface.
func (e *concurrentExecutor) AppendTask(t concurrentTask) {
	e.tasks <- t
}

// Run implements the ConcurrentExecutor interface.
func (e *concurrentExecutor) Run(ctx context.Context) {
	for range e.concurrency {
		e.workers.Go(func() {
			for {
				select {
				case <-ctx.Done():
					return

				case t := <-e.tasks:
					if err := t(); err != nil {
						if !errors.Is(err, context.Canceled) {
							logutil.Errorf("failed to execute task: %v", err)
						}
					}
				}
			}
		})
	}
}

// GetConcurrency implements the ConcurrentExecutor interface.
func (e *concurrentExecutor) GetConcurrency() int {
	return e.concurrency
}

func stringifySlice(req any, f func(any) string) string {
	buf := &bytes.Buffer{}
	v := reflect.ValueOf(req)
	buf.WriteRune('[')
	if v.Kind() == reflect.Slice {
		for i := 0; i < v.Len(); i++ {
			if i > 0 {
				buf.WriteRune(',')
			}
			buf.WriteString(f(v.Index(i).Interface()))
		}
	}
	buf.WriteRune(']')
	buf.WriteString(fmt.Sprintf("[%d]", v.Len()))
	return buf.String()
}

func stringifyMap(req any, f func(any, any) string) string {
	buf := &bytes.Buffer{}
	v := reflect.ValueOf(req)
	buf.WriteRune('{')
	if v.Kind() == reflect.Map {
		keys := v.MapKeys()
		for i, key := range keys {
			if i > 0 {
				buf.WriteRune(',')
			}
			buf.WriteString(f(key.Interface(), v.MapIndex(key).Interface()))
		}
	}
	buf.WriteRune('}')
	buf.WriteString(fmt.Sprintf("[%d]", v.Len()))
	return buf.String()
}

func execReadSql(
	ctx context.Context,
	op client.TxnOperator,
	sql string,
	disableLog bool,
) (executor.Result, error) {
	// copy from compile.go runSqlWithResult
	service := op.GetWorkspace().(*Transaction).proc.GetService()
	v, ok := moruntime.ServiceRuntime(service).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		panic(fmt.Sprintf("missing sql executor in service %q", service))
	}
	exec := v.(executor.SQLExecutor)
	proc := op.GetWorkspace().(*Transaction).proc
	opts := executor.Options{}.
		WithDisableIncrStatement().
		WithTxn(op).
		WithTimeZone(proc.GetSessionInfo().TimeZone)
	if disableLog {
		opts = opts.WithStatementOption(executor.StatementOption{}.WithDisableLog())
	}
	return exec.Exec(ctx, sql, opts)
}

func fillTsVecForSysTableQueryBatch(bat *batch.Batch, ts types.TS, m *mpool.MPool) error {
	return fillTsVecForSysTableQueryBatchWithAppend(bat, ts, m, nil)
}

// appendTS is a scoped fault injection for testing partial timestamp allocation.
// The production path uses the normal append directly.
func fillTsVecForSysTableQueryBatchWithAppend(bat *batch.Batch, ts types.TS, m *mpool.MPool, appendTS func(*vector.Vector, types.TS, *mpool.MPool) error) error {
	tsvec := vector.NewVec(types.T_TS.ToType())
	var err error
	if appendTS == nil {
		for i := 0; i < bat.RowCount(); i++ {
			if err = vector.AppendFixed(tsvec, ts, false, m); err != nil {
				break
			}
		}
	} else {
		for i := 0; i < bat.RowCount(); i++ {
			if err = appendTS(tsvec, ts, m); err != nil {
				break
			}
		}
	}
	if err != nil {
		tsvec.Free(m)
		return err
	}
	bat.Vecs = append([]*vector.Vector{bat.Vecs[0] /*rowid*/, tsvec}, bat.Vecs[1:]...)
	return nil
}

// shrinkBatchWithRowids shrinks the batch with rowids
// the first column of the batch is rowids and all belong to the same block id
// the rowids are 0-based and consecutive
// Example:
// bat:
//
//	[blk0-0, blk0-1, blk0-2, blk0-3, blk0-4]
//	[1, 2, 3, 4, 5]
//
// toDeleteOffsets: [1, 3]
// result:
//
//	[blk0-0, blk0-1, blk0-2]
//	[1, 3, 5]
func shrinkBatchWithRowids(
	bat *batch.Batch,
	toDeleteOffsets []int64,
) {
	bat.Shrink(toDeleteOffsets, true)
	if bat.RowCount() == 0 {
		return
	}
	rowids := vector.MustFixedColWithTypeCheck[objectio.Rowid](bat.Vecs[0])
	for i := range rowids {
		rowids[i].SetRowOffset(uint32(i))
	}
}
