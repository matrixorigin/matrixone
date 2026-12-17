// Copyright 2024 Matrix Origin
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
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

const (
	sqlPrintLen            = 200
	fakeSql                = "fakeSql"
	createTable            = "create table"
	createTableIfNotExists = "create table if not exists"

	TargetDbName = "test_intra_system_change_propagation"
)

var _ Consumer = &interalSqlConsumer{}

type interalSqlConsumer struct {
	cnUUID              string
	cnEngine            engine.Engine
	cnTxnClient         client.TxnClient
	internalSqlExecutor executor.SQLExecutor
	jobName             string

	dataRetriever DataRetriever
	tableInfo     *plan.TableDef

	targetTableName string

	// prefix of sql statement, e.g. `insert into xx values ...`
	insertPrefix []byte
	upsertPrefix []byte
	deletePrefix []byte
	// suffix of sql statement, e.g. `;` or `);`
	insertSuffix []byte
	deleteSuffix []byte

	// buf of row data from batch, e.g. values part of insert statement `insert into xx values (a),(b),(c)`
	// or `where ... in ... ` part of delete statement `delete from xx where pk in ((a),(b),(c))`
	rowBuf []byte
	// prefix of row buffer, e.g. `(`
	insertRowPrefix []byte
	deleteRowPrefix []byte
	// separator of col buffer, e.g. `,` or `and`
	insertColSeparator []byte
	deleteColSeparator []byte
	// suffix of row buffer, e.g. `)`
	insertRowSuffix []byte
	deleteRowSuffix []byte
	// separator of row buffer, e.g. `,` or `or`
	insertRowSeparator []byte
	deleteRowSeparator []byte

	// only contains user defined column types, no mo meta cols
	insertTypes []*types.Type
	// maps each visible insert column slot to its vector index in a ChangesHandle insert batch
	insertColSrcIdx []int
	// only contains pk columns
	deleteTypes []*types.Type
	// used for delete multi-col pk
	pkColNames []string

	// for collect row data, allocate only once
	insertRow []any
	deleteRow []any

	// insert or delete of last record, used for combine inserts and deletes
	preRowType RowType

	maxAllowedPacket uint64

	inited bool
}

func NewInteralSqlConsumer(
	cnUUID string,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	tableDef *plan.TableDef,
	jobID JobID,
	info *ConsumerInfo,
) (Consumer, error) {
	s := &interalSqlConsumer{
		tableInfo:   tableDef,
		jobName:     jobID.JobName,
		cnUUID:      cnUUID,
		cnEngine:    cnEngine,
		cnTxnClient: cnTxnClient,
	}
	s.maxAllowedPacket = uint64(1024 * 1024)
	logutil.Infof("iscp mysqlSinker(%v) maxAllowedPacket = %d", tableDef.Name, s.maxAllowedPacket)

	v, ok := moruntime.ServiceRuntime(cnUUID).
		GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		panic("missing lock service")
	}

	exec := v.(executor.SQLExecutor)
	s.internalSqlExecutor = exec
	s.targetTableName = fmt.Sprintf("test_table_%d_%v", tableDef.TblId, jobID.JobName)
	logutil.Infof("iscp %v->%vs", tableDef.Name, s.targetTableName)

	s.rowBuf = make([]byte, 0, 1024)

	// prefix and suffix
	s.insertPrefix = []byte(fmt.Sprintf("Insert INTO `%s`.`%s` VALUES ", TargetDbName, s.targetTableName))
	s.upsertPrefix = []byte(fmt.Sprintf("Replace INTO `%s`.`%s` VALUES ", TargetDbName, s.targetTableName))
	s.insertSuffix = []byte(";")
	s.insertRowPrefix = []byte("(")
	s.insertColSeparator = []byte(",")
	s.insertRowSuffix = []byte(")")
	s.insertRowSeparator = []byte(",")
	//                                     deleteRowSeparator
	//      |<- deletePrefix  ->| 			       v
	// e.g. delete from t1 where pk1=a1 and pk2=a2 or pk1=b1 and pk2=b2 or pk1=c1 and pk2=c2 ...;
	//                                   ^
	//                            deleteColSeparator
	s.deletePrefix = []byte(fmt.Sprintf("DELETE FROM `%s`.`%s` WHERE ", TargetDbName, s.targetTableName))
	s.deleteSuffix = []byte(";")
	s.deleteRowPrefix = []byte("")
	s.deleteColSeparator = []byte(" and ")
	s.deleteRowSuffix = []byte("")
	s.deleteRowSeparator = []byte(" or ")

	// types
	batchIdx := 0
	for _, col := range tableDef.Cols {
		if isRowIDCol(col) {
			continue
		}
		srcIdx := batchIdx
		batchIdx++
		// skip internal and hidden columns
		if _, ok := catalog.InternalColumns[col.Name]; ok || col.Hidden {
			continue
		}

		s.insertTypes = append(s.insertTypes, &types.Type{
			Oid:   types.T(col.Typ.Id),
			Width: col.Typ.Width,
			Scale: col.Typ.Scale,
		})
		s.insertColSrcIdx = append(s.insertColSrcIdx, srcIdx)
	}
	for _, name := range tableDef.Pkey.Names {
		s.pkColNames = append(s.pkColNames, name)
		col := tableDef.Cols[tableDef.Name2ColIndex[name]]
		s.deleteTypes = append(s.deleteTypes, &types.Type{
			Oid:   types.T(col.Typ.Id),
			Width: col.Typ.Width,
			Scale: col.Typ.Scale,
		})
	}

	// rows
	s.insertRow = make([]any, len(s.insertTypes))
	s.deleteRow = make([]any, 1)

	// pre
	s.preRowType = NoOp

	return s, nil
}

func (s *interalSqlConsumer) createTargetTable(ctx context.Context) error {
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, s.dataRetriever.GetAccountID())
	ctx, cancel := context.WithTimeout(ctx, time.Minute*5)
	defer cancel()

	// Consumers are recreated for every iteration. Check the current tenant's
	// schema instead of planning two no-op DDL statements on every warm run.
	// Do not cache readiness across instances: a target may have been dropped.
	exists, err := s.targetTableExists(ctx)
	if err != nil || exists {
		return err
	}

	createDBSql := fmt.Sprintf("create database if not exists %s", TargetDbName)
	srcCreateSql := s.tableInfo.Createsql
	if len(srcCreateSql) < len(createTableIfNotExists) || !strings.EqualFold(srcCreateSql[:len(createTableIfNotExists)], createTableIfNotExists) {
		srcCreateSql = createTableIfNotExists + srcCreateSql[len(createTable):]
	}
	tableStart := len(createTableIfNotExists)
	tableEnd := strings.Index(srcCreateSql, "(")
	newTablePart := fmt.Sprintf("%s.%s", TargetDbName, s.targetTableName)
	createTableSql := srcCreateSql[:tableStart] + " " + newTablePart + srcCreateSql[tableEnd:]
	result, err := s.internalSqlExecutor.Exec(ctx, createDBSql, executor.Options{})
	result.Close()
	if err != nil {
		return err
	}
	result, err = s.internalSqlExecutor.Exec(ctx, createTableSql, executor.Options{})
	result.Close()
	return err
}

func (s *interalSqlConsumer) targetTableExists(ctx context.Context) (exists bool, err error) {
	txn, err := getTxn(ctx, s.cnEngine, s.cnTxnClient, "internalSqlConsumer target lookup")
	if err != nil {
		return false, err
	}
	defer func() {
		err = finishISCPTransaction(ctx, txn, err)
	}()
	db, err := s.cnEngine.Database(ctx, TargetDbName, txn)
	if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return db.RelationExists(ctx, s.targetTableName, nil)
}

func (s *interalSqlConsumer) Consume(ctx context.Context, data DataRetriever) (err error) {
	s.dataRetriever = data
	data.GetAccountID()
	data.GetTableID()

	if !s.inited {
		err = s.createTargetTable(ctx)
		if err != nil {
			return err
		}
		s.inited = true
	}

	if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "consume" {
		objectio.WaitForISCPExecutorFault(ctx, msg)
		return moerr.NewInternalErrorNoCtx(msg)
	}
	if msg, injected := objectio.ISCPExecutorInjected(); injected && strings.HasPrefix(msg, "consumeWithJobName") {
		strs := strings.Split(msg, ":")
		for i := 1; i < len(strs); i++ {
			if s.jobName == strs[i] {
				objectio.WaitForISCPExecutorFault(ctx, msg)
				return moerr.NewInternalErrorNoCtx(strs[0])
			}
		}
	}

	switch data.GetDataType() {
	case ISCPDataType_Snapshot:
		for {
			iscpData := data.Next()
			noMoreData, err := s.consumeData(ctx, data.GetDataType(), iscpData, nil)
			if err != nil {
				return err
			}
			if noMoreData {
				return nil
			}
		}
	case ISCPDataType_Tail:
		ctx := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
		ctx, cancel := context.WithTimeout(ctx, time.Minute*5)
		defer cancel()
		var txn client.TxnOperator
		txn, err = getTxn(ctx, s.cnEngine, s.cnTxnClient, "internalSqlConsumer")
		if err != nil {
			return err
		}

		defer func() {
			err = finishISCPTransaction(ctx, txn, err)
		}()

		for {
			iscpData := data.Next()
			noMoreData, err := s.consumeData(ctx, data.GetDataType(), iscpData, txn)
			if err != nil {
				return err
			}
			if noMoreData {
				return nil
			}
		}
	default:
		panic("logic error")
	}

}
func (s *interalSqlConsumer) consumeData(ctx context.Context, dataType int8, iscpData *ISCPData, txn client.TxnOperator) (noMoreData bool, err error) {
	if iscpData == nil {
		noMoreData = true
		return
	}
	defer iscpData.Done()
	if iscpData.err != nil {
		return false, iscpData.err
	}
	insertBatch := iscpData.insertBatch
	deleteBatch := iscpData.deleteBatch
	noMoreData = iscpData.noMoreData
	if noMoreData {

		if s.dataRetriever.GetDataType() != ISCPDataType_Snapshot {
			err = s.dataRetriever.UpdateWatermark(ctx, s.cnUUID, txn)
			if err != nil {
				return
			}
		}
		return
	}

	if dataType == ISCPDataType_Snapshot {
		err = s.sinkSnapshot(ctx, insertBatch)
		if err != nil {
			return
		}
	} else if dataType == ISCPDataType_Tail {
		err = s.sinkTail(ctx, insertBatch, deleteBatch, txn)
		if err != nil {
			return
		}
	} else {
		panic("logic error")
	}
	return
}

func (s *interalSqlConsumer) sinkSnapshot(ctx context.Context, bat *AtomicBatch) error {
	var err error

	// if last row is not insert row, means this is the first snapshot batch
	sqlBuffer := make([]byte, 0)

	for _, bat := range bat.Batches {
		for i := 0; i < batchRowCount(bat); i++ {
			if len(sqlBuffer) == 0 {
				sqlBuffer = append(sqlBuffer, s.upsertPrefix...)
				s.preRowType = UpsertRow
			}
			// step1: get row from the batch
			if s.insertColSrcIdx != nil {
				err = extractProjectedRowFromEveryVector(ctx, bat, i, s.insertRow, s.insertColSrcIdx)
			} else {
				err = extractRowFromEveryVector(ctx, bat, i, s.insertRow)
			}
			if err != nil {
				return err
			}

			// step2: transform rows into sql parts
			if err = s.getInsertRowBuf(ctx); err != nil {
				return err
			}

			// step3: append to sqlBuf, send sql if sqlBuf is full
			if sqlBuffer, err = s.appendSqlBuf(ctx, UpsertRow, sqlBuffer, nil); err != nil {
				return err
			}
		}
	}
	err = s.tryFlushSqlBuf(ctx, nil, sqlBuffer)
	if err != nil {
		return err
	}
	return nil
}

// insertBatch and deleteBatch is sorted by ts
// for the same ts, delete first, then insert
func (s *interalSqlConsumer) sinkTail(ctx context.Context, insertBatch, deleteBatch *AtomicBatch, txn client.TxnOperator) error {
	var err error

	insertIter := insertBatch.GetProjectedRowIterator(s.insertColSrcIdx).(*atomicBatchRowIter)
	deleteIter := deleteBatch.GetRowIterator().(*atomicBatchRowIter)
	defer func() {
		insertIter.Close()
		deleteIter.Close()
	}()

	// output sql until one iterator reach the end
	insertIterHasNext, deleteIterHasNext := insertIter.Next(), deleteIter.Next()

	sqlBuffer := make([]byte, 0)
	// output the rest of delete iterator
	for deleteIterHasNext {
		if len(sqlBuffer) == 0 {
			sqlBuffer = append(sqlBuffer, s.deletePrefix...)
			s.preRowType = DeleteRow
		}
		if sqlBuffer, err = s.sinkDelete(ctx, deleteIter, sqlBuffer, txn); err != nil {
			return err
		}
		// get next item
		deleteIterHasNext = deleteIter.Next()
	}
	err = s.tryFlushSqlBuf(ctx, txn, sqlBuffer)
	if err != nil {
		return err
	}
	sqlBuffer = make([]byte, 0)
	// output the rest of insert iterator
	for insertIterHasNext {
		if len(sqlBuffer) == 0 {
			sqlBuffer = append(sqlBuffer, s.insertPrefix...)
			s.preRowType = InsertRow
		}
		if sqlBuffer, err = s.sinkInsert(ctx, insertIter, sqlBuffer, txn); err != nil {
			return err
		}
		// get next item
		insertIterHasNext = insertIter.Next()
	}
	err = s.tryFlushSqlBuf(ctx, txn, sqlBuffer)
	if err != nil {
		return err
	}
	return nil
}

func (s *interalSqlConsumer) sinkInsert(ctx context.Context, insertIter *atomicBatchRowIter, sqlBuffer []byte, txn client.TxnOperator) (res []byte, err error) {
	// if last row is not insert row, need complete the last sql first
	if s.preRowType != InsertRow {
		panic("logic error")
	}

	// step1: get row from the batch
	if err = insertIter.Row(ctx, s.insertRow); err != nil {
		return
	}

	// step2: transform rows into sql parts
	if err = s.getInsertRowBuf(ctx); err != nil {
		return
	}

	// step3: append to sqlBuf
	if res, err = s.appendSqlBuf(ctx, InsertRow, sqlBuffer, txn); err != nil {
		return
	}

	return
}

func (s *interalSqlConsumer) sinkDelete(ctx context.Context, deleteIter *atomicBatchRowIter, sqlBuffer []byte, txn client.TxnOperator) (res []byte, err error) {
	// if last row is not insert row, need complete the last sql first
	if s.preRowType != DeleteRow {
		panic("logic error")
	}

	// step1: get row from the batch
	if err = deleteIter.Row(ctx, s.deleteRow); err != nil {
		return
	}

	// step2: transform rows into sql parts
	if err = s.getDeleteRowBuf(ctx); err != nil {
		return
	}

	// step3: append to sqlBuf
	if res, err = s.appendSqlBuf(ctx, DeleteRow, sqlBuffer, txn); err != nil {
		return
	}

	return
}

func (s *interalSqlConsumer) tryFlushSqlBuf(ctx context.Context, txn client.TxnOperator, sqlBuffer []byte) (err error) {
	if len(sqlBuffer) == 0 {
		return
	}
	if txn == nil {
		ctx := context.WithValue(ctx, defines.TenantIDKey{}, s.dataRetriever.GetAccountID())
		ctx, cancel := context.WithTimeout(ctx, time.Minute*5)
		defer cancel()
		var result executor.Result
		result, err = s.internalSqlExecutor.Exec(ctx, string(sqlBuffer), executor.Options{})
		result.Close()
		if err != nil {
			logutil.Errorf("iscp interalSqlConsumer(%v) send sql failed, err: %v, sql: %s", s.tableInfo.Name, err, sqlBuffer[:])
		}
		return
	}
	var result executor.Result
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, s.dataRetriever.GetAccountID())
	result, err = ExecWithResult(ctx, string(sqlBuffer), s.cnUUID, txn)
	result.Close()
	if err != nil {
		logutil.Errorf("iscp interalSqlConsumer(%v) send sql failed, err: %v, sql: %s", s.tableInfo.Name, err, sqlBuffer[:])
	}
	return
}

// appendSqlBuf appends rowBuf to sqlBuf if not exceed its cap
// otherwise, send sql to downstream first, then reset sqlBuf and append
func (s *interalSqlConsumer) appendSqlBuf(ctx context.Context, rowType RowType, sqlBuffer []byte, txn client.TxnOperator) (res []byte, err error) {
	suffixLen := len(s.insertSuffix)
	if rowType == DeleteRow {
		suffixLen = len(s.deleteSuffix)
	}
	if rowType == UpsertRow {
		suffixLen = len(s.insertSuffix)
	}

	// if s.sqlBuf has no enough space
	if len(sqlBuffer)+len(s.rowBuf)+suffixLen > int(s.maxAllowedPacket) {
		switch rowType {
		case InsertRow:
			if len(sqlBuffer) == len(s.insertPrefix) {
				panic("logic error")
			}
		case DeleteRow:
			if len(sqlBuffer) == len(s.deletePrefix) {
				panic("logic error")
			}
		case UpsertRow:
			if len(sqlBuffer) == len(s.upsertPrefix) {
				panic("logic error")
			}
		default:
			panic(fmt.Sprintf("invalid row type %d", rowType))
		}
		// complete sql statement
		if s.isNonEmptyInsertStmt(sqlBuffer) || s.isNonEmptyUpsertStmt(sqlBuffer) {
			sqlBuffer = appendBytes(sqlBuffer, s.insertSuffix)
		}
		if s.isNonEmptyDeleteStmt(sqlBuffer) {
			sqlBuffer = appendBytes(sqlBuffer, s.deleteSuffix)
		}
		if err = s.tryFlushSqlBuf(ctx, txn, sqlBuffer); err != nil {
			return nil, err
		}
		sqlBuffer = make([]byte, 0)

		// reset s.sqlBuf
		switch rowType {
		case InsertRow:
			sqlBuffer = append(sqlBuffer, s.insertPrefix...)
		case DeleteRow:
			sqlBuffer = append(sqlBuffer, s.deletePrefix...)
		case UpsertRow:
			sqlBuffer = append(sqlBuffer, s.upsertPrefix...)
		default:
			panic(fmt.Sprintf("invalid row type %d", rowType))
		}
	}

	// append bytes
	if s.isNonEmptyInsertStmt(sqlBuffer) || s.isNonEmptyUpsertStmt(sqlBuffer) {
		sqlBuffer = appendBytes(sqlBuffer, s.insertRowSeparator)
	}
	if s.isNonEmptyDeleteStmt(sqlBuffer) {
		sqlBuffer = appendBytes(sqlBuffer, s.deleteRowSeparator)
	}
	sqlBuffer = append(sqlBuffer, s.rowBuf...)
	return sqlBuffer, nil
}

func (s *interalSqlConsumer) isNonEmptyDeleteStmt(sqlBuffer []byte) bool {
	return s.preRowType == DeleteRow && len(sqlBuffer) > len(s.deletePrefix)
}

func (s *interalSqlConsumer) isNonEmptyInsertStmt(sqlBuffer []byte) bool {
	return s.preRowType == InsertRow && len(sqlBuffer) > len(s.insertPrefix)
}

func (s *interalSqlConsumer) isNonEmptyUpsertStmt(sqlBuffer []byte) bool {
	return s.preRowType == UpsertRow && len(sqlBuffer) > len(s.upsertPrefix)
}

// getInsertRowBuf convert insert row to string
func (s *interalSqlConsumer) getInsertRowBuf(ctx context.Context) (err error) {
	s.rowBuf = appendBytes(s.rowBuf[:0], s.insertRowPrefix)
	for i := 0; i < len(s.insertRow); i++ {
		if i != 0 {
			s.rowBuf = appendBytes(s.rowBuf, s.insertColSeparator)
		}
		//transform column into text values
		if s.rowBuf, err = convertColIntoSql(ctx, s.insertRow[i], s.insertTypes[i], s.rowBuf); err != nil {
			return
		}
	}
	s.rowBuf = appendBytes(s.rowBuf, s.insertRowSuffix)
	return
}

var unpackWithSchema = types.UnpackWithSchema

// getDeleteRowBuf convert delete row to string
func (s *interalSqlConsumer) getDeleteRowBuf(ctx context.Context) (err error) {
	s.rowBuf = appendBytes(s.rowBuf[:0], s.deleteRowPrefix)

	if len(s.deleteTypes) == 1 {
		// single column pk
		s.rowBuf = appendBytes(s.rowBuf, []byte(s.pkColNames[0]+"="))
		// transform column into text values
		if s.rowBuf, err = convertColIntoSql(ctx, s.deleteRow[0], s.deleteTypes[0], s.rowBuf); err != nil {
			return
		}
	} else {
		// composite pk
		var pkTuple types.Tuple
		if pkTuple, _, err = unpackWithSchema(s.deleteRow[0].([]byte)); err != nil {
			return
		}
		for i, pkEle := range pkTuple {
			if i > 0 {
				s.rowBuf = appendBytes(s.rowBuf, s.deleteColSeparator)
			}
			//transform column into text values
			s.rowBuf = appendBytes(s.rowBuf, []byte(s.pkColNames[i]+"="))
			if s.rowBuf, err = convertColIntoSql(ctx, pkEle, s.deleteTypes[i], s.rowBuf); err != nil {
				return
			}
		}
	}

	s.rowBuf = appendBytes(s.rowBuf, s.deleteRowSuffix)
	return
}
