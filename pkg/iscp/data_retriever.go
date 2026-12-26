// Copyright 2022 Matrix Origin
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

package iscp

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

func MarshalJobStatus(status *JobStatus) (string, error) {
	jsonBytes, err := json.Marshal(status)
	if err != nil {
		return "", err
	}
	return string(jsonBytes), nil
}

func UnmarshalJobStatus(jsonByte []byte) (*JobStatus, error) {
	decoded, err := decodeISCPJSON(jsonByte)
	if err != nil {
		return nil, err
	}
	var jobStatus JobStatus
	err = json.Unmarshal(decoded, &jobStatus)
	if err != nil {
		return nil, err
	}
	return &jobStatus, nil
}
func NewISCPData(
	noMoreData bool,
	insertBatch *AtomicBatch,
	deleteBatch *AtomicBatch,
	err error,
) *ISCPData {
	d := &ISCPData{
		noMoreData:  noMoreData,
		insertBatch: insertBatch,
		deleteBatch: deleteBatch,
		err:         err,
	}
	return d
}

func (d *ISCPData) SetSourceTableID(tableID uint64) *ISCPData {
	if d != nil {
		d.SourceTableID = tableID
	}
	return d
}

func (d *ISCPData) Set(cnt int) {
	d.refcnt.Add(int32(cnt))
}

func (d *ISCPData) Done() {
	// if ctx of data retreiver is cancelled, dr.Next return nil
	if d == nil {
		return
	}
	if d.refcnt.TryRelease() {
		if d.insertBatch != nil {
			d.insertBatch.Close()
			d.insertBatch = nil
		}
		if d.deleteBatch != nil {
			d.deleteBatch.Close()
			d.deleteBatch = nil
		}
	}
}

func (d *ISCPData) Close() {
	if d == nil {
		return
	}
	if d.insertBatch != nil {
		d.insertBatch.Close()
		d.insertBatch = nil
	}
	if d.deleteBatch != nil {
		d.deleteBatch.Close()
		d.deleteBatch = nil
	}
}

const (
	ISCPDataType_Snapshot int8 = iota
	ISCPDataType_Tail
)

type DataRetrieverImpl struct {
	accountID uint32
	tableID   uint64
	jobName   string
	status    *JobStatus
	jobID     uint64
	lsn       uint64

	typ            int8
	atomicSnapshot bool
	insertDataCh   chan *ISCPData
	ctx            context.Context
	cancel         context.CancelFunc
	err            error

	mu sync.Mutex
}

func NewDataRetriever(
	ctx context.Context,
	accountID uint32,
	tableID uint64,
	jobName string,
	jobID uint64,
	status *JobStatus,
	lsn uint64,
	dataType int8,
) *DataRetrieverImpl {
	ctx, cancel := context.WithCancel(ctx)
	return &DataRetrieverImpl{
		accountID:    accountID,
		tableID:      tableID,
		jobName:      jobName,
		jobID:        jobID,
		status:       status,
		lsn:          lsn,
		insertDataCh: make(chan *ISCPData, 1),
		typ:          dataType,
		ctx:          ctx,
		cancel:       cancel,
	}
}

func (r *DataRetrieverImpl) Next() *ISCPData {
	var data *ISCPData
	select {
	case <-r.ctx.Done():
		return &ISCPData{
			noMoreData: true,
			err:        r.terminalError(),
		}
	case data = <-r.insertDataCh:
	}
	return data
}

// GetToTS returns the iteration's upper bound, the same status.To that UpdateWatermark persists.
func (r *DataRetrieverImpl) GetToTS() types.TS {
	if r.status == nil {
		return types.TS{}
	}
	return r.status.To
}

func (r *DataRetrieverImpl) UpdateWatermark(ctx context.Context,
	cnUUID string,
	txn client.TxnOperator) error {

	if r.IsCanceled() {
		return r.terminalError()
	}
	ctxWithSysAccount := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctxWithSysAccount, cancel := context.WithTimeout(ctxWithSysAccount, time.Minute*5)
	defer cancel()

	if r.typ == ISCPDataType_Snapshot && !r.atomicSnapshot {
		return nil
	}
	statusJson, err := MarshalJobStatus(r.status)
	if err != nil {
		return err
	}
	r.status.LSN = r.lsn
	updateWatermarkSQL := cdc.CDCSQLBuilder.ISCPLogUpdateResultSQL(
		r.accountID,
		r.tableID,
		r.jobName,
		r.jobID,
		r.status.To,
		statusJson,
		r.status.Stage,
		r.status.LifecycleVersion,
		ISCPJobState_Completed,
		r.status.LSN,
	)
	if r.atomicSnapshot {
		// Abandoned-job repair can clear Running before the next owner
		// advances the LSN. Neither a repaired nor a retired job may commit.
		updateWatermarkSQL += fmt.Sprintf(" AND drop_at IS NULL AND job_state = %d", ISCPJobState_Running)
	}
	res, err := ExecWithResult(ctxWithSysAccount, updateWatermarkSQL, cnUUID, txn)
	if err != nil {
		return err
	}
	defer res.Close()
	if res.AffectedRows != 1 {
		return newISCPStatusCASLostError(
			"iscp update watermark", r.jobName, r.jobID, res.AffectedRows)
	}
	return nil
}

func (r *DataRetrieverImpl) GetDataType() int8 {
	return r.typ
}

func (r *DataRetrieverImpl) GetAccountID() uint32 {
	return r.accountID
}

func (r *DataRetrieverImpl) GetTableID() uint64 {
	return r.tableID
}

func (r *DataRetrieverImpl) GetFromTS() types.TS {
	return r.status.From
}

func (r *DataRetrieverImpl) SetNextBatch(data *ISCPData) bool {
	if r.hasError() {
		return false
	}
	select {
	case r.insertDataCh <- data:
		if r.IsCanceled() {
			select {
			case queued := <-r.insertDataCh:
				if queued == data {
					return false
				}
			default:
			}
		}
		return true
	case <-r.ctx.Done():
		return false
	}
}

func (r *DataRetrieverImpl) hasError() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.err != nil
}

func (r *DataRetrieverImpl) terminalError() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return r.err
	}
	return r.ctx.Err()
}

// after error occurs, the data retriever won't consume any more data
func (r *DataRetrieverImpl) SetError(err error) {
	r.Cancel(err)
}

func (r *DataRetrieverImpl) Cancel(err error) {
	if r.hasError() {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.err != nil {
		return
	}
	r.cancel()
	r.err = err
	for {
		select {
		case data := <-r.insertDataCh:
			data.Done()
		default:
			return
		}
	}
}

func (r *DataRetrieverImpl) IsCanceled() bool {
	if r.hasError() {
		return true
	}
	select {
	case <-r.ctx.Done():
		return true
	default:
		return false
	}
}

func (r *DataRetrieverImpl) Close() {
	close(r.insertDataCh)
}
