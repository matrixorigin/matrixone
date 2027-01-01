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
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	iscpmeta "github.com/matrixorigin/matrixone/pkg/iscp/metadata"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"go.uber.org/zap"
)

func MarshalJobSpec(jobSpec *JobSpec) (string, error) {
	if jobSpec == nil {
		return "", mvdefinition.Invalid("nil job specification")
	}
	if jobSpec.ConsumerType == int8(ConsumerType_MaterializedView) {
		if err := jobSpec.MVReference.Validate(); err != nil {
			return "", err
		}
		if jobSpec.IndexName != "" {
			return "", mvdefinition.Invalid("MV job has index selector")
		}
		// The catalog definition is the only authority for refresh SQL and state.
		wire := *jobSpec
		wire.RefreshSQL, wire.IncrementalSpec, wire.RefreshMethod = "", "", ""
		wire.Columns = nil
		jobSpec = &wire
	} else if jobSpec.MVReference != nil {
		return "", mvdefinition.Invalid("MV reference on non-MV job")
	}

	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(jobSpec); err != nil {
		return "", err
	}
	return strings.TrimSuffix(buf.String(), "\n"), nil
}

func UnmarshalJobSpec(jsonByte []byte) (*JobSpec, error) {
	// Return a parsed specification alongside a semantic error so replay can
	// quarantine this job using its durable row key, then continue other jobs.
	decoded, err := decodeISCPJSON(jsonByte)
	if err != nil {
		return nil, err
	}
	var spec JobSpec
	if err := json.Unmarshal(decoded, &spec); err != nil {
		return nil, err
	}
	if spec.MVReference != nil {
		if spec.ConsumerType != int8(ConsumerType_MaterializedView) || spec.IndexName != "" {
			return &spec, mvdefinition.Invalid("unsupported MV job envelope")
		}
		if err := spec.MVReference.Validate(); err != nil {
			return &spec, err
		}
	} else if spec.ConsumerType != int8(ConsumerType_IndexSync) && spec.ConsumerType != int8(ConsumerType_CNConsumer) {
		return &spec, mvdefinition.Invalid("unsupported consumer type %d", spec.ConsumerType)
	}
	return &spec, nil
}

var ExecWithResult = func(
	ctx context.Context,
	sql string,
	cnUUID string,
	txn client.TxnOperator,
	statementOptions ...executor.StatementOption,
) (executor.Result, error) {
	v, ok := moruntime.ServiceRuntime(cnUUID).GetGlobalVariables(moruntime.InternalSQLExecutor)
	if !ok {
		panic("missing lock service")
	}

	exec := v.(executor.SQLExecutor)
	opts := executor.Options{}.
		// All runSql and runSqlWithResult is a part of input sql, can not incr statement.
		// All these sub-sql's need to be rolled back and retried en masse when they conflict in pessimistic mode
		WithDisableIncrStatement().
		WithTxn(txn)
	if len(statementOptions) > 0 {
		opts = opts.WithStatementOption(statementOptions[0])
	}

	return exec.Exec(ctx, sql, opts)
}

// runInCallerTxn executes fn exactly once. The caller owns the transaction and
// its statement lifecycle, so retryable errors must escape to the caller, which
// can roll back and replay the whole statement. Retrying only fn can reuse
// writes left by the failed attempt in the transaction workspace.
func runInCallerTxn(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return fn()
}

// RegisterJob create jobs. return true if create, return false if task already exists, return error when error
// JobID.DBName: required, the name of the database.
// JobID.TableName: required, the name of the table.
// JobID.JobName: required, used to distinguish jobs on the same table.
//
//	Each job on the same table must have a unique job name.
//	If a duplicate job name is encountered, the returned 'ok' will be false,
//	and the original job will be kept without creating a new one.
//
// JobSpec.ConsumerInfo.ConsumerType: required, the type of downstream consumer.
//
//	The consumer will be generated according to this type during synchronization.
//
// JobSpec.ConsumerInfo.ColumnNames: optional, currently not effective (TODO).
//
//	Specifies the columns needed by the downstream consumer.
//	If empty, the consumer will receive all columns of the table.
//
// JobSpec.Priority: optional, the priority for acquiring a worker during execution, currently not effective (TODO).
// JobSpec.TriggerSpec.JobType: optional, if not set, it will be set to TriggerType_Default.
// JobSpec.TriggerSpec.Schedule: should be filled according to the triggertype.
//
//	For example, for TriggerType_Default, no need to fill;
//	for TriggerType_Timed, Interval and share should be specified.
func RegisterJob(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	jobSpec *JobSpec,
	jobID *JobID,
	startFromNow bool,
) (ok bool, err error) {
	err = runInCallerTxn(ctx, func() error {
		ok, err = registerJob(ctx, cnUUID, txn, jobSpec, jobID, startFromNow)
		return err
	})
	return
}

func UnregisterJobsByDBName(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	dbName string,
) (err error) {
	return runInCallerTxn(ctx, func() error {
		return unregisterJobsByDBName(ctx, cnUUID, txn, dbName)
	})
}

// MarkJobsErrorBySourceTable preserves materialized results when any source
// relation is dropped. Jobs may be anchored on the dropped source or on a
// different source, so dependency matching must use the complete job spec.
func MarkJobsErrorBySourceTable(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	sourceTableID uint64,
	errMsg string,
) error {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("SELECT table_id, job_name, job_id, job_spec FROM mo_catalog.mo_iscp_log WHERE account_id = %d AND drop_at IS NULL", accountID)
	result, err := ExecWithResult(ctx, query, cnUUID, txn)
	if err != nil {
		// Generic table DROP/RENAME paths run in deployments and tests where
		// the optional ISCP catalog has not been bootstrapped. No MV job can
		// exist without mo_iscp_log, so dependency invalidation is a no-op in
		// that state. Other catalog and executor failures must still abort DDL.
		if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
			return nil
		}
		return err
	}
	defer result.Close()
	type jobRef struct {
		tableID, jobID uint64
		name           string
	}
	refs := make([]jobRef, 0)
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		tableIDs := vector.MustFixedColWithTypeCheck[uint64](cols[0])
		names := executor.GetStringRows(cols[1])
		jobIDs := vector.MustFixedColWithTypeCheck[uint64](cols[2])
		for i := 0; i < rows; i++ {
			spec, decodeErr := UnmarshalJobSpec([]byte(cols[3].GetStringAt(i)))
			if decodeErr != nil {
				continue
			}
			if materializedViewJobReferencesSource(spec, sourceTableID) {
				refs = append(refs, jobRef{tableID: tableIDs[i], jobID: jobIDs[i], name: names[i]})
			}
		}
		return true
	})
	status, err := json.Marshal(&JobStatus{ErrorCode: 1, ErrorMsg: errMsg})
	if err != nil {
		return err
	}
	quotedStatus := strings.NewReplacer(`\`, `\\`, "'", "''").Replace(string(status))
	for _, ref := range refs {
		quotedName := strings.NewReplacer(`\`, `\\`, "'", "''").Replace(ref.name)
		update := fmt.Sprintf("UPDATE mo_catalog.mo_iscp_log SET job_state = %d, job_status = '%s' WHERE account_id = %d AND table_id = %d AND job_name = '%s' AND job_id = %d AND drop_at IS NULL",
			ISCPJobState_Error, quotedStatus, accountID, ref.tableID, quotedName, ref.jobID)
		updated, updateErr := ExecWithResult(ctx, update, cnUUID, txn)
		if updateErr != nil {
			return updateErr
		}
		updated.Close()
	}
	return nil
}

func materializedViewJobReferencesSource(spec *JobSpec, sourceTableID uint64) bool {
	if spec == nil || spec.ConsumerType != int8(ConsumerType_MaterializedView) {
		return false
	}
	for _, source := range spec.ConsumerInfo.SourceTableInfos() {
		if source.TableID == sourceTableID {
			return true
		}
	}
	return false
}

func materializedViewJobMatchesTarget(spec *JobSpec, dbName, tableName string, targetID ...uint64) bool {
	if spec != nil && spec.MVReference != nil && len(targetID) > 0 {
		return spec.ConsumerType == int8(ConsumerType_MaterializedView) && spec.MVReference.TargetID == targetID[0]
	}

	return spec != nil &&
		spec.ConsumerType == int8(ConsumerType_MaterializedView) &&
		strings.EqualFold(spec.ConsumerInfo.DBName, dbName) &&
		strings.EqualFold(spec.ConsumerInfo.TableName, tableName)
}

// UnregisterMaterializedView drops every active generation of one MV without
// resolving its source table. Job names are not unique because database/table
// underscores can collide, so the target identity comes from the job spec.
func UnregisterMaterializedView(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	dbName string,
	tableName string,
	targetID ...uint64,
) error {
	return retry(ctx, func() error {
		return unregisterMaterializedView(ctx, cnUUID, txn, dbName, tableName, targetID...)
	}, DefaultRetryTimes, DefaultRetryInterval, DefaultRetryDuration)
}

func unregisterMaterializedView(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	dbName string,
	tableName string,
	targetID ...uint64,
) error {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	ctxWithSysAccount := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	query := fmt.Sprintf("SELECT table_id, job_name, job_id, job_spec FROM mo_catalog.mo_iscp_log WHERE account_id = %d AND drop_at IS NULL", accountID)
	result, err := ExecWithResult(ctxWithSysAccount, query, cnUUID, txn)
	if err != nil {
		return err
	}
	defer result.Close()
	type jobRef struct {
		tableID, jobID uint64
		name           string
	}
	refs := make([]jobRef, 0)
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		tableIDs := vector.MustFixedColWithTypeCheck[uint64](cols[0])
		names := executor.GetStringRows(cols[1])
		jobIDs := vector.MustFixedColWithTypeCheck[uint64](cols[2])
		for i := 0; i < rows; i++ {
			spec, decodeErr := UnmarshalJobSpec([]byte(cols[3].GetStringAt(i)))
			matchesIDName := len(targetID) > 0 && targetID[0] != 0 && names[i] == fmt.Sprintf("materialized_view_%d", targetID[0])
			if matchesIDName || decodeErr == nil && materializedViewJobMatchesTarget(spec, dbName, tableName, targetID...) {
				refs = append(refs, jobRef{tableID: tableIDs[i], jobID: jobIDs[i], name: names[i]})
			}
		}
		return true
	})
	for _, ref := range refs {
		update := cdc.CDCSQLBuilder.ISCPLogUpdateDropAtSQL(accountID, ref.tableID, ref.name, ref.jobID)
		updated, updateErr := ExecWithResult(ctxWithSysAccount, update, cnUUID, txn)
		if updateErr != nil {
			return updateErr
		}
		updated.Close()
	}
	return nil
}

func unregisterJobsByDBName(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	dbName string,
) (err error) {
	ctxWithSysAccount := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctxWithSysAccount, cancel := context.WithTimeout(ctxWithSysAccount, time.Minute*5)
	defer cancel()
	var tenantId uint32
	var tableIDs []uint64
	defer func() {
		var logger func(msg string, fields ...zap.Field)
		if err != nil {
			logger = logutil.Error
		} else {
			logger = logutil.Info
		}
		logger(
			"ISCP-Task unregister jobs by db name",
			zap.Uint32("tenantID", tenantId),
			zap.String("dbName", dbName),
			zap.Any("tableIDs", tableIDs),
			zap.Error(err),
		)
	}()
	if tenantId, err = defines.GetAccountId(ctx); err != nil {
		return
	}
	getTIDsSql := fmt.Sprintf(
		"SELECT rel_id from mo_catalog.mo_tables where account_id = %d and reldatabase = %s",
		tenantId,
		sqlquote.String(dbName),
	)
	result, err := ExecWithResult(ctxWithSysAccount, getTIDsSql, cnUUID, txn)
	if err != nil {
		return
	}
	defer result.Close()
	tableIDs = make([]uint64, 0)
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		currentIDs := vector.MustFixedColWithTypeCheck[uint64](cols[0])
		tableIDs = append(tableIDs, currentIDs...)
		return true
	})

	if len(tableIDs) > 0 {
		tableIDStr := ""
		for i, tid := range tableIDs {
			if i != 0 {
				tableIDStr += ","
			}
			tableIDStr += fmt.Sprintf("%d", tid)
		}
		updateDropAtSql := fmt.Sprintf("UPDATE mo_catalog.mo_iscp_log SET drop_at = now() WHERE account_id = %d AND table_id IN (%s)", tenantId, tableIDStr)
		result, err = ExecWithResult(ctxWithSysAccount, updateDropAtSql, cnUUID, txn)
		if err != nil {
			return
		}
		result.Close()
	}
	return
}

func registerJob(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	jobSpec *JobSpec,
	jobID *JobID,
	startFromNow bool,
) (ok bool, err error) {
	ctxWithSysAccount := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctxWithSysAccount, cancel := context.WithTimeout(ctxWithSysAccount, time.Minute*5)
	startTs := types.TS{}
	if startFromNow {
		startTs = types.TimestampToTS(txn.SnapshotTS())
	}
	defer cancel()
	var tenantId uint32
	var tableID uint64
	var dropped bool
	var internalJobID uint64
	defer func() {
		var logger func(msg string, fields ...zap.Field)
		if err != nil {
			logger = logutil.Error
		} else {
			logger = logutil.Info
		}
		logger(
			"ISCP-Task RegisterJob",
			zap.Uint32("tenantID", tenantId),
			zap.Uint64("tableID", tableID),
			zap.String("dbName", jobID.DBName),
			zap.String("tableName", jobID.TableName),
			zap.String("jobName", jobID.JobName),
			zap.Uint64("jobID", internalJobID),
			zap.Bool("create new", ok),
			zap.Bool("dropped", dropped),
			zap.String("startTs", startTs.ToString()),
			zap.Error(err),
		)
	}()
	if tenantId, err = defines.GetAccountId(ctx); err != nil {
		return
	}
	if err = jobSpec.validateRowBudget(); err != nil {
		return
	}
	if jobSpec.TriggerSpec.JobType == 0 {
		jobSpec.TriggerSpec.JobType = TriggerType_Default
	}
	emptyJobStatus := JobStatus{}
	if jobSpec.ConsumerInfo.InitSQL != "" {
		// Publish the lifecycle policy with registration so first-start recovery
		// can distinguish this generation from legacy split-transaction InitSQL.
		emptyJobStatus.LifecycleVersion = atomicInitLifecycleVersion
		encoded := base64.StdEncoding.EncodeToString([]byte(jobSpec.ConsumerInfo.InitSQL))
		jobSpec.ConsumerInfo.InitSQL = encoded
	} else {
		emptyJobStatus.Stage = JobStage_Running
	}
	var dbID uint64
	tableID, dbID, err = getTableID(
		ctxWithSysAccount,
		cnUUID,
		txn,
		tenantId,
		jobID.DBName,
		jobID.TableName,
	)
	if err != nil {
		return
	}
	jobSpec.SrcTable = TableInfo{
		DBID:      dbID,
		TableID:   tableID,
		DBName:    jobID.DBName,
		TableName: jobID.TableName,
	}
	// Resolve every source in the same transaction as the anchor. The anchor
	// remains SrcTable for compatibility with existing log readers.
	sources := jobSpec.ConsumerInfo.SourceTableInfos()
	if len(sources) == 0 {
		sources = []TableInfo{jobSpec.SrcTable}
	}
	if len(sources) > MaxSourceTables {
		return false, moerr.NewInternalErrorNoCtxf("too many ISCP source tables: %d", len(sources))
	}
	resolved := make([]TableInfo, 0, len(sources))
	seenSources := make(map[[2]uint64]struct{}, len(sources))
	for _, source := range sources {
		if source.TableID == 0 {
			source.TableID, source.DBID, err = getTableID(
				ctxWithSysAccount, cnUUID, txn, tenantId, source.DBName, source.TableName)
			if err != nil {
				return
			}
		}
		key := [2]uint64{source.DBID, source.TableID}
		if _, exists := seenSources[key]; exists {
			continue
		}
		seenSources[key] = struct{}{}
		resolved = append(resolved, source)
	}
	if len(resolved) == 0 {
		resolved = []TableInfo{jobSpec.SrcTable}
	}
	jobSpec.SrcTables = resolved
	jobSpec.SrcTable = resolved[0]
	tableID = jobSpec.SrcTable.TableID
	exist, dropped, prevID, err := queryIndexLog(
		ctxWithSysAccount,
		cnUUID,
		txn,
		tenantId,
		tableID,
		jobID.JobName,
	)
	if err != nil {
		return
	}
	if exist && !dropped {
		return
	}
	ok = true
	jobSpecJson, err := MarshalJobSpec(jobSpec)
	if err != nil {
		return
	}
	jobStatusJson, err := json.Marshal(emptyJobStatus)
	if err != nil {
		return
	}
	internalJobID = prevID + 1
	sql := cdc.CDCSQLBuilder.ISCPLogInsertSQL(
		tenantId,
		tableID,
		jobID.JobName,
		internalJobID,
		jobSpecJson,
		ISCPJobState_Completed,
		startTs,
		string(jobStatusJson),
	)
	result, err := ExecWithResult(ctxWithSysAccount, sql, cnUUID, txn)
	if err != nil {
		return
	}
	result.Close()
	return
}

// return true if delete success, return false if no task found, return error when delete failed.
func UnregisterJob(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	jobID *JobID,
) (ok bool, err error) {
	err = runInCallerTxn(ctx, func() error {
		ok, err = unregisterJob(ctx, cnUUID, txn, jobID)
		return err
	})
	return
}

func LookupJobLog(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	jobID *JobID,
) (accountID uint32, tableID uint64, internalJobID uint64, exists bool, dropped bool, err error) {
	ctxWithSysAccount := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctxWithSysAccount, cancel := context.WithTimeout(ctxWithSysAccount, time.Minute*5)
	defer cancel()
	accountID, err = defines.GetAccountId(ctx)
	if err != nil {
		return
	}
	tableID, _, err = getTableID(
		ctxWithSysAccount,
		cnUUID,
		txn,
		accountID,
		jobID.DBName,
		jobID.TableName,
	)
	if err != nil {
		return
	}
	exists, dropped, internalJobID, err = queryIndexLog(
		ctxWithSysAccount,
		cnUUID,
		txn,
		accountID,
		tableID,
		jobID.JobName,
	)
	return
}

// RenameIndexJob moves an active consumer in the ALTER transaction. Its name
// is part of the worker identity. Retire the fenced generation and allocate a
// fresh one even when the destination was previously used by this table.
func RenameIndexJob(
	ctx context.Context, service string, txn client.TxnOperator, tableID uint64,
	old, next string, drain func(JobRuntimeKey) error,
) error {
	account, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	src, dst := iscpmeta.IndexJobName(old), iscpmeta.IndexJobName(next)
	exists, dropped, generation, err := queryIndexLog(ctx, service, txn, account, tableID, src)
	if err != nil || !exists || dropped {
		// A replicated table may have no local consumer.
		return err
	}
	exists, dropped, previous, err := queryIndexLog(ctx, service, txn, account, tableID, dst)
	if err != nil {
		return err
	}
	if (exists && !dropped) || previous+1 == 0 {
		return moerr.NewInternalErrorf(ctx, "cannot allocate ISCP generation for index %q", next)
	}
	if err := drain(NewJobRuntimeKey(account, tableID, src, generation)); err != nil {
		return err
	}
	execOne := func(sql string) error {
		result, err := ExecWithResult(ctx, sql, service, txn)
		if err != nil {
			return err
		}
		defer result.Close()
		if result.AffectedRows != 1 {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return nil
	}
	retire := cdc.CDCSQLBuilder.ISCPLogUpdateDropAtSQL(account, tableID, src, generation)
	if err := execOne(retire + " AND drop_at IS NULL"); err != nil {
		return err
	}
	// In-flight work resumes at the last committed watermark, as on
	// takeover. Preserve stopped jobs, the initialization template and status.
	return execOne(fmt.Sprintf("insert into mo_catalog.mo_iscp_log "+
		"(account_id,table_id,job_name,job_id,job_spec,job_state,watermark,job_status,create_at,drop_at) "+
		"select account_id,table_id,%s,%d,json_set(job_spec,'$.IndexName',%s),"+
		"if(job_state in (%d,%d),%d,job_state),watermark,job_status,create_at,null "+
		"from mo_catalog.mo_iscp_log where account_id=%d and table_id=%d and job_name=%s and job_id=%d and drop_at is not null",
		sqlquote.String(dst), previous+1, sqlquote.String(next),
		ISCPJobState_Pending, ISCPJobState_Running, ISCPJobState_Completed,
		account, tableID, sqlquote.String(src), generation))
}

func RenameSrcTable(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	dbID, tbID uint64,
	oldTableName, newTableName string,
) (err error) {
	return runInCallerTxn(ctx, func() error {
		return renameSrcTable(ctx, cnUUID, txn, dbID, tbID, oldTableName, newTableName)
	})
}

func renameSrcTable(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	dbID, tableID uint64,
	oldTableName, newTableName string,
) (err error) {
	ctxWithSysAccount := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctxWithSysAccount, cancel := context.WithTimeout(ctxWithSysAccount, time.Minute*5)
	defer cancel()
	var tenantId uint32
	jobNames := make([]string, 0)
	defer func() {
		var logger func(msg string, fields ...zap.Field)
		if err != nil {
			logger = logutil.Error
		} else {
			logger = logutil.Info
		}
		logger(
			"ISCP-Task rename src table",
			zap.Uint32("tenantID", tenantId),
			zap.Uint64("dbID", dbID),
			zap.Uint64("tableID", tableID),
			zap.String("oldTableName", oldTableName),
			zap.String("newTableName", newTableName),
			zap.Any("jobNames", jobNames),
			zap.Error(err),
		)
	}()
	if tenantId, err = defines.GetAccountId(ctx); err != nil {
		return
	}
	selectJobSql := fmt.Sprintf("SELECT job_name, job_id, job_spec FROM mo_catalog.mo_iscp_log WHERE account_id = %d AND table_id = %d", tenantId, tableID)
	result, err := ExecWithResult(ctxWithSysAccount, selectJobSql, cnUUID, txn)
	if err != nil {
		return
	}
	defer result.Close()
	type renamedJob struct {
		name          string
		id            uint64
		specification string
	}
	var jobs []renamedJob
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		currentJobIDs := vector.MustFixedColWithTypeCheck[uint64](cols[1])
		for i := 0; i < rows; i++ {
			jobSpecStr := cols[2].GetStringAt(i)
			var jobSpec *JobSpec
			jobSpec, err = UnmarshalJobSpec([]byte(jobSpecStr))
			if err != nil {
				return false
			}
			if jobSpec.ConsumerType == int8(ConsumerType_MaterializedView) {
				continue
			}
			jobSpec.ConsumerInfo.TableName = newTableName
			jobSpec.ConsumerInfo.SrcTable.TableName = newTableName
			for j := range jobSpec.ConsumerInfo.SrcTables {
				source := &jobSpec.ConsumerInfo.SrcTables[j]
				if source.TableID == tableID && (source.DBID == 0 || source.DBID == dbID) {
					source.TableName = newTableName
				}
			}
			var newJobSpecStr string
			newJobSpecStr, err = MarshalJobSpec(jobSpec)
			if err != nil {
				return false
			}
			jobs = append(jobs, renamedJob{name: cols[0].GetStringAt(i), id: currentJobIDs[i], specification: newJobSpecStr})
			jobNames = append(jobNames, cols[0].GetStringAt(i))
		}
		return true
	})
	if err != nil {
		return
	}
	for _, job := range jobs {
		sql := cdc.CDCSQLBuilder.ISCPLogUpdateJobSpecSQL(
			tenantId,
			tableID,
			job.name,
			job.id,
			job.specification)
		result, err = ExecWithResult(ctxWithSysAccount, sql, cnUUID, txn)
		if err != nil {
			return
		}
		result.Close()
	}
	return
}

// RenamePendingInitSQL applies r to the vars of the InitSQL template of each job of the
// table that has not run its InitSQL yet. An InitSQL that is not a template is unchanged.
func RenamePendingInitSQL(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	tableID uint64,
	r compileplugin.InitSQLRename,
) error {
	return runInCallerTxn(ctx, func() error {
		return renamePendingInitSQL(ctx, cnUUID, txn, tableID, r)
	})
}

func renamePendingInitSQL(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	tableID uint64,
	r compileplugin.InitSQLRename,
) (err error) {
	tenantID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	ctxWithSysAccount := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	selectJobSQL := fmt.Sprintf("SELECT job_name, job_id, job_spec, job_status FROM mo_catalog.mo_iscp_log "+
		"WHERE account_id = %d AND table_id = %d AND drop_at IS NULL", tenantID, tableID)
	result, err := ExecWithResult(ctxWithSysAccount, selectJobSQL, cnUUID, txn)
	if err != nil {
		return err
	}
	defer result.Close()
	var jobNames, jobSpecs []string
	var jobIDs []uint64
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		ids := vector.MustFixedColWithTypeCheck[uint64](cols[1])
		for i := 0; i < rows; i++ {
			var spec *JobSpec
			if spec, err = UnmarshalJobSpec([]byte(cols[2].GetStringAt(i))); err != nil {
				return false
			}
			var status *JobStatus
			if status, err = UnmarshalJobStatus([]byte(cols[3].GetStringAt(i))); err != nil {
				return false
			}
			if !jobNeedsInitSQL(spec, status) {
				continue
			}
			var oldSQL []byte
			if oldSQL, err = base64.StdEncoding.DecodeString(spec.ConsumerInfo.InitSQL); err != nil {
				return false
			}
			var t *compileplugin.InitSQLTemplate
			var ok bool
			if t, ok, err = compileplugin.DecodeInitSQLTemplate(string(oldSQL)); err != nil {
				return false
			}
			if !ok || !t.Rename(r) {
				continue
			}
			var initSQL string
			if initSQL, err = t.Encode(); err != nil {
				return false
			}
			spec.ConsumerInfo.InitSQL = base64.StdEncoding.EncodeToString([]byte(initSQL))
			var specStr string
			if specStr, err = MarshalJobSpec(spec); err != nil {
				return false
			}
			jobNames = append(jobNames, cols[0].GetStringAt(i))
			jobIDs = append(jobIDs, ids[i])
			jobSpecs = append(jobSpecs, specStr)
		}
		return true
	})
	if err != nil {
		return err
	}
	for i := range jobNames {
		sql := cdc.CDCSQLBuilder.ISCPLogUpdateJobSpecSQL(tenantID, tableID, jobNames[i], jobIDs[i], jobSpecs[i])
		res, err := ExecWithResult(ctxWithSysAccount, sql, cnUUID, txn)
		if err != nil {
			return err
		}
		res.Close()
	}
	logutil.Info("ISCP-Task rename pending init sql",
		zap.Uint32("tenantID", tenantID),
		zap.Uint64("tableID", tableID),
		zap.Strings("jobNames", jobNames),
	)
	return nil
}

func UpdateJobSpec(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	jobID *JobID,
	jobSpec *JobSpec,
) (err error) {
	return runInCallerTxn(ctx, func() error {
		return updateJobSpec(ctx, cnUUID, txn, jobID, jobSpec)
	})
}

func updateJobSpec(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	jobID *JobID,
	jobSpec *JobSpec,
) (err error) {
	var tenantId uint32
	var tableID uint64
	var jobSpecJson string
	var internalJobID uint64
	defer func() {
		var logger func(msg string, fields ...zap.Field)
		if err != nil {
			logger = logutil.Error
		} else {
			logger = logutil.Info
		}
		logger(
			"ISCP-Task UnregisterJob",
			zap.Uint32("tenantID", tenantId),
			zap.Uint64("tableID", tableID),
			zap.String("dbName", jobID.DBName),
			zap.String("tableName", jobID.TableName),
			zap.String("jobName", jobID.JobName),
			zap.Uint64("jobID", internalJobID),
			zap.String("jobSpec", jobSpecJson),
			zap.Error(err),
		)
	}()
	if tenantId, err = defines.GetAccountId(ctx); err != nil {
		return
	}
	if err = jobSpec.validateRowBudget(); err != nil {
		return
	}
	if jobSpec.TriggerSpec.JobType == 0 {
		jobSpec.TriggerSpec.JobType = TriggerType_Default
	}
	ctxWithSysAccount := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	tableID, dbID, err := getTableID(
		ctxWithSysAccount,
		cnUUID,
		txn,
		tenantId,
		jobID.DBName,
		jobID.TableName,
	)
	if err != nil {
		return
	}
	jobSpec.SrcTable = TableInfo{
		DBID:      dbID,
		TableID:   tableID,
		DBName:    jobID.DBName,
		TableName: jobID.TableName,
	}
	jobSpecJson, err = MarshalJobSpec(jobSpec)
	if err != nil {
		return
	}
	exist, dropped, internalJobID, err := queryIndexLog(
		ctx,
		cnUUID,
		txn,
		tenantId,
		tableID,
		jobID.JobName,
	)
	if err != nil {
		return
	}
	if !exist || dropped {
		err = moerr.NewInternalErrorNoCtx("job not found")
		return
	}
	sql := cdc.CDCSQLBuilder.ISCPLogUpdateJobSpecSQL(
		tenantId,
		tableID,
		jobID.JobName,
		internalJobID,
		jobSpecJson,
	)
	result, err := ExecWithResult(ctxWithSysAccount, sql, cnUUID, txn)
	result.Close()
	return
}

type initSQLRetirementKey struct{}

// An index initialization may retire its own job generation and register its
// successor. Only that transaction's successful retirement can relax the
// active-row predicate on its completion CAS.
type initSQLRetirement struct {
	job     JobRuntimeKey
	txn     client.TxnOperator
	retired atomic.Bool
}

func unregisterJob(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	jobID *JobID,
) (ok bool, err error) {
	var tenantId uint32
	var tableID uint64
	var dropped bool
	var internalJobID uint64
	defer func() {
		var logger func(msg string, fields ...zap.Field)
		if err != nil {
			logger = logutil.Error
		} else {
			logger = logutil.Info
		}
		logger(
			"ISCP-Task UnregisterJob",
			zap.Uint32("tenantID", tenantId),
			zap.Uint64("tableID", tableID),
			zap.String("dbName", jobID.DBName),
			zap.String("tableName", jobID.TableName),
			zap.String("jobName", jobID.JobName),
			zap.Uint64("jobID", internalJobID),
			zap.Bool("delete", ok),
			zap.Bool("dropped", dropped),
			zap.Error(err),
		)
	}()
	if tenantId, err = defines.GetAccountId(ctx); err != nil {
		return
	}
	ctxWithSysAccount := context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	tableID, _, err = getTableID(
		ctxWithSysAccount,
		cnUUID,
		txn,
		tenantId,
		jobID.DBName,
		jobID.TableName,
	)
	if err != nil {
		return
	}
	exist, dropped, internalJobID, err := queryIndexLog(
		ctxWithSysAccount,
		cnUUID,
		txn,
		tenantId,
		tableID,
		jobID.JobName,
	)
	if err != nil {
		return
	}
	if !exist || dropped {
		return
	}
	ok = true
	sql := cdc.CDCSQLBuilder.ISCPLogUpdateDropAtSQL(
		tenantId,
		tableID,
		jobID.JobName,
		internalJobID,
	)
	retirement, _ := ctx.Value(initSQLRetirementKey{}).(*initSQLRetirement)
	ownInit := retirement != nil && retirement.txn == txn &&
		retirement.job == NewJobRuntimeKey(tenantId, tableID, jobID.JobName, internalJobID)
	if ownInit {
		sql += " AND drop_at IS NULL"
	}
	result, err := ExecWithResult(ctxWithSysAccount, sql, cnUUID, txn)
	if err != nil {
		return
	}
	defer result.Close()
	if ownInit {
		if result.AffectedRows != 1 {
			return false, newISCPStatusCASLostError("iscp init sql retire job", jobID.JobName, internalJobID, result.AffectedRows)
		}
		retirement.retired.Store(true)
	}
	return
}

func getTableID(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	tenantId uint32,
	dbName string,
	tableName string,
) (tableID, dbID uint64, err error) {
	tableIDSql := cdc.CDCSQLBuilder.GetTableIDSQL(
		tenantId,
		dbName,
		tableName,
	)
	result, err := ExecWithResult(ctx, tableIDSql, cnUUID, txn)
	if err != nil {
		return
	}
	defer result.Close()
	totalRows := 0
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		totalRows += rows
		if totalRows > 1 {
			err = moerr.NewInternalErrorNoCtx(fmt.Sprintf("invalid rows %d", totalRows))
			return false
		}
		tableID = vector.MustFixedColWithTypeCheck[uint64](cols[0])[0]
		dbID = vector.MustFixedColWithTypeCheck[uint64](cols[1])[0]
		return true
	})
	if err != nil {
		return 0, 0, err
	}
	if tableID == 0 {
		return 0, -0, moerr.NewInternalErrorNoCtx(fmt.Sprintf("tableID is 0, tableIDSql %s", tableIDSql))
	}
	return
}

func queryIndexLog(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	tenantId uint32,
	tableID uint64,
	jobName string,
) (exist, dropped bool, prevID uint64, err error) {
	selectSql := cdc.CDCSQLBuilder.ISCPLogSelectByTableSQL(
		tenantId,
		tableID,
		jobName,
	)
	result, err := ExecWithResult(ctx, selectSql, cnUUID, txn)
	if err != nil {
		return
	}
	defer result.Close()
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows != 0 {
			exist = true
		}
		dropped = true
		ids := vector.MustFixedColWithTypeCheck[uint64](cols[1])
		for i := 0; i < rows; i++ {
			if cols[0].IsNull(uint64(i)) {
				dropped = false
				prevID = ids[i]
				return false
			}
			if ids[i] > prevID {
				prevID = ids[i]
			}
		}
		return true
	})
	return
}

// The catalog JSON column stores ByteJson binary, not JSON text. Decode at
// this boundary so malformed durable rows can be quarantined during replay.
func decodeISCPJSON(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return nil, mvdefinition.Invalid("empty ISCP storage JSON")
	}
	value := types.DecodeJson(data)
	if !bytejson.IsValidByteJson(value) {
		return nil, mvdefinition.Invalid("malformed ISCP storage JSON")
	}
	decoded, err := value.MarshalJSON()
	if err != nil || !json.Valid(decoded) {
		return nil, mvdefinition.Invalid("malformed ISCP storage JSON")
	}
	return decoded, nil
}
