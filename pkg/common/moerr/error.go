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

package moerr

import (
	"context"
	"encoding"
	"encoding/hex"
	"fmt"
	"io"
	"sync/atomic"

	moerrpb "github.com/matrixorigin/matrixone/pkg/pb/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/stack"
)

const MySQLDefaultSqlState = "HY000"

// Keep the upstream serialized codes for runtime native function errors.
const (
	ErrWrongParamCountToNativeFct uint16 = 20333
	ErrAESInvalidIV               uint16 = 20334
	ErrUnknownCharacterSet        uint16 = 20355
	ErrUnknownCollation           uint16 = 20356
	ErrCollationCharsetMismatch   uint16 = 20357
	ErrWrongValueForVar           uint16 = 20358
)

const (
	// 0 - 99 is OK.  They do not contain info, and are special handled
	// using a static instance, no alloc.
	Ok              uint16 = 0
	OkStopCurrRecur uint16 = 1
	OkExpectedEOF   uint16 = 2 // Expected End Of File
	OkExpectedEOB   uint16 = 3 // Expected End of Batch
	OkExpectedDup   uint16 = 4 // Expected Duplicate

	OkExpectedPossibleDup uint16 = 5 // Expected Possible Duplicate

	// OkExpectedNotSafeToStartTransfer is not an error, but is expected
	// phenomenon that the connection is not safe to transfer to other nodes.
	OkExpectedNotSafeToStartTransfer uint16 = 6
	//mysql client sends the COM_QUIT to the server before closing the connection.
	MysqlClientQuit uint16 = 7
	// A prepared session was valid at prepare time, but the active role
	// catalog now prevents replay. The proxy can retry after a cooldown.
	OkExpectedMigrationPolicyChanged uint16 = 8
	// Prepared state is still being changed or cannot be replayed. Closing
	// the handle may make the connection eligible without a server response.
	OkExpectedMigrationPreparedState uint16 = 9
	// A catalog change can restore the authenticated primary role.
	OkExpectedMigrationRoleChanged uint16 = 10
	// Restoring the destination's table-name mode can make replay safe.
	OkExpectedMigrationTableNameModeChanged uint16 = 11

	OkMax uint16 = 99

	// 100 - 200 is Info
	ErrInfo     uint16 = 100
	ErrLoadInfo uint16 = 101

	// 100 - 200 is WARNING
	ErrWarn uint16 = 200
	// In some cases, for example, varchar(N), truncated is a warning instead error.
	ErrWarnDataTruncated uint16 = 201

	// Group 1: Internal errors
	ErrStart                       uint16 = 20100
	ErrInternal                    uint16 = 20101
	ErrNYI                         uint16 = 20102
	ErrOOM                         uint16 = 20103
	ErrQueryInterrupted            uint16 = 20104
	ErrNotSupported                uint16 = 20105
	ErrRemoteDispatchNotRegistered uint16 = 20106
	ErrMPoolCapacity               uint16 = 20107
	ErrQueryTimeout                uint16 = 20108

	// Group 2: numeric and functions
	ErrDivByZero                   uint16 = 20200
	ErrOutOfRange                  uint16 = 20201
	ErrTruncatedWrongValue         uint16 = 20208
	ErrDataTruncated               uint16 = 20202
	ErrInvalidArg                  uint16 = 20203
	ErrTruncatedWrongValueForField uint16 = 20204
	ErrTooBigPrecision             uint16 = 20205
	ErrRegexpIllegalArgument       uint16 = 20206
	ErrGroupConcatCut              uint16 = 20209
	ErrEnumSetValueTruncated       uint16 = 20210

	// Group 3: invalid input
	ErrBadConfig            uint16 = 20300
	ErrInvalidInput         uint16 = 20301
	ErrSyntaxError          uint16 = 20302
	ErrParseError           uint16 = 20303
	ErrConstraintViolation  uint16 = 20304
	ErrDuplicate            uint16 = 20305
	ErrRoleGrantedToSelf    uint16 = 20306
	ErrDuplicateEntry       uint16 = 20307
	ErrWrongValueCountOnRow uint16 = 20308
	ErrBadFieldError        uint16 = 20309
	ErrWrongDatetimeSpec    uint16 = 20310
	ErrUpgrateError         uint16 = 20311
	ErrInvalidTz            uint16 = 20312
	ErrUnsupportedDML       uint16 = 20313
	ErrOperandColumns       uint16 = 20314
	ErrSubqueryNo1Row       uint16 = 20315
	ErrInvalidTypeForJSON   uint16 = 20316
	ErrUnknownStmtHandler   uint16 = 20317
	ErrViewWrongList        uint16 = 20318
	ErrWrongArguments       uint16 = 20319
	ErrDerivedMustHaveAlias uint16 = 20320
	ErrWrongUsage           uint16 = 20321
	ErrUpdateTableUsed      uint16 = 20322
	ErrWindowInvalidUse     uint16 = 20323
	ErrViewSelectTmpTable   uint16 = 20324
	ErrCannotConvertString  uint16 = 20337

	ErrIllegalMixOfCollations uint16 = 20338
	// Keep the serialized code distinct from errors already allocated on main.
	ErrDupValueInType           uint16 = 20353
	ErrInvalidJSONPathWildcard  uint16 = 20340
	ErrInvalidJSONPath          uint16 = 20359
	ErrInvalidJSONPathArrayCell uint16 = 20372
	// ErrJSONTable carries the MySQL code of a JSON_TABLE error.
	ErrJSONTable uint16 = 20390

	ErrInvalidJSONCharset      uint16 = 20331
	ErrInvalidJSONTextInParam  uint16 = 20366
	ErrInvalidTypeForJSONParam uint16 = 20368
	ErrJSONDocumentNullKey     uint16 = 20369
	ErrJSONVacuousPath         uint16 = 20370
	ErrJSONBadOneOrAllArg      uint16 = 20371

	ErrDropNonExistsTable    uint16 = 20345
	ErrBadNullError          uint16 = 20364
	ErrGeneratedColumnValue  uint16 = 20361
	ErrUngroupedColumn       uint16 = 20362
	ErrUnsupportedPS         uint16 = 20367
	ErrLocalInfileDisabled   uint16 = 20360
	ErrAggregateWithoutGroup uint16 = 20363

	// Group 4: unexpected state and io errors
	ErrInvalidState                             uint16 = 20400
	ErrLogServiceNotReady                       uint16 = 20401
	ErrBadDB                                    uint16 = 20402
	ErrNoSuchTable                              uint16 = 20403
	ErrEmptyVector                              uint16 = 20404
	ErrFileNotFound                             uint16 = 20405
	ErrFileAlreadyExists                        uint16 = 20406
	ErrUnexpectedEOF                            uint16 = 20407
	ErrEmptyRange                               uint16 = 20408
	ErrSizeNotMatch                             uint16 = 20409
	ErrNoProgress                               uint16 = 20410
	ErrInvalidPath                              uint16 = 20411
	ErrShortWrite                               uint16 = 20412
	ErrInvalidWrite                             uint16 = 20413
	ErrShortBuffer                              uint16 = 20414
	ErrNoDB                                     uint16 = 20415
	ErrNoWorkingStore                           uint16 = 20416
	ErrNoHAKeeper                               uint16 = 20417
	ErrInvalidTruncateLsn                       uint16 = 20418
	ErrNotLeaseHolder                           uint16 = 20419
	ErrDBAlreadyExists                          uint16 = 20420
	ErrTableAlreadyExists                       uint16 = 20421
	ErrNoService                                uint16 = 20422
	ErrDupServiceName                           uint16 = 20423
	ErrWrongService                             uint16 = 20424
	ErrBadS3Config                              uint16 = 20425
	ErrBadView                                  uint16 = 20426
	ErrInvalidTask                              uint16 = 20427
	ErrInvalidServiceIndex                      uint16 = 20428
	ErrDragonboatTimeout                        uint16 = 20429
	ErrDragonboatTimeoutTooSmall                uint16 = 20430
	ErrDragonboatInvalidDeadline                uint16 = 20431
	ErrDragonboatRejected                       uint16 = 20432
	ErrDragonboatInvalidPayloadSize             uint16 = 20433
	ErrDragonboatShardNotReady                  uint16 = 20434
	ErrDragonboatSystemClosed                   uint16 = 20435
	ErrDragonboatInvalidRange                   uint16 = 20436
	ErrDragonboatShardNotFound                  uint16 = 20437
	ErrDragonboatOtherSystemError               uint16 = 20438
	ErrDropNonExistsDB                          uint16 = 20439
	ErrResultFileNotFound                       uint16 = 20440
	ErrFunctionAlreadyExists                    uint16 = 20441
	ErrDropNonExistsFunction                    uint16 = 20442
	ErrNoConfig                                 uint16 = 20443
	ErrNoSuchSequence                           uint16 = 20444
	ErrProcedureAlreadyExists                   uint16 = 20445
	ErrTooManyFields                            uint16 = 20446
	ErrDupFieldName                             uint16 = 20447
	ErrMultiplePriKey                           uint16 = 20448
	ErrTooManyKeys                              uint16 = 20449
	ErrTooManyKeyParts                          uint16 = 20450
	ErrWrongColumnName                          uint16 = 20451
	ErrWrongNameForIndex                        uint16 = 20452
	ErrInvalidDefault                           uint16 = 20453
	ErrDropIndexNeededInForeignKey              uint16 = 20454
	ErrFKIncompatibleColumns                    uint16 = 20455
	ErrForeignKeyColumnCannotChangeChild        uint16 = 20456
	ErrForeignKeyColumnCannotChange             uint16 = 20457
	ErrForeignKeyOnPartitioned                  uint16 = 20458
	ErrKeyColumnDoesNotExist                    uint16 = 20459
	ErrCantDropFieldOrKey                       uint16 = 20460
	ErrTableMustHaveColumns                     uint16 = 20461
	ErrCantRemoveAllFields                      uint16 = 20462
	ErrFkColumnCannotDrop                       uint16 = 20463
	ErrFkColumnCannotDropChild                  uint16 = 20464
	ErrDependentByPartitionFunction             uint16 = 20465
	ErrAlterOperationNotSupportedReasonFkRename uint16 = 20466
	ErrPrimaryCantHaveNull                      uint16 = 20467
	ErrPartitionMgmtOnNonpartitioned            uint16 = 20468
	ErrFKRowIsReferenced                        uint16 = 20469
	ErrDuplicateKeyName                         uint16 = 20470
	ErrFKNoReferencedRow2                       uint16 = 20471
	ErrBlobCantHaveDefault                      uint16 = 20472
	ErrCantCompileForPrepare                    uint16 = 20473
	ErrTableMustHaveAVisibleColumn              uint16 = 20474
	ErrKeyDoesNotExist                          uint16 = 20475
	ErrMaxPreparedStmtCountReached              uint16 = 20476
	ErrTruncateIllegalFK                        uint16 = 20477
	// 20478 through 20490 are reserved by both 4.2-dev and main.
	ErrCheckConstraintNotFound uint16 = 20491

	// Group 5: rpc errors
	//
	// ErrRPCTimeout rpc timeout
	// Indicates the operation timed out before completion.
	ErrRPCTimeout uint16 = 20500
	// ErrClientClosed rpc client closed
	// Indicates the rpc client has been closed. The caller should check
	// their shutdown logic to determine if retry is appropriate.
	ErrClientClosed uint16 = 20501
	// ErrBackendClosed backend connection closed
	// Indicates the backend connection was closed. This may be due to
	// network issues or server-side closure.
	ErrBackendClosed uint16 = 20502
	// ErrStreamClosed rpc stream closed
	// Indicates the rpc stream has ended.
	ErrStreamClosed uint16 = 20503
	// ErrNoAvailableBackend no available backend
	// Indicates no healthy backend is currently available.
	ErrNoAvailableBackend uint16 = 20504
	// ErrBackendCannotConnect cannot establish connection
	// Indicates the connection attempt to backend failed.
	ErrBackendCannotConnect uint16 = 20505
	// ErrServiceUnavailable service temporarily unavailable
	// Indicates the service is temporarily overloaded or down.
	ErrServiceUnavailable uint16 = 20506
	// ErrConnectionReset connection was reset by peer
	// Indicates the connection was forcibly closed by remote.
	ErrConnectionReset uint16 = 20507
	// ErrAllCNServersBusy all CN servers are busy
	// Indicates all CN servers are overloaded, typically due to too many active transactions.
	ErrAllCNServersBusy uint16 = 20508

	// Group 6: txn
	// ErrTxnAborted read and write a transaction that has been rolled back.
	ErrTxnClosed uint16 = 20600
	// ErrTxnWriteConflict write conflict error for concurrent transactions
	ErrTxnWriteConflict uint16 = 20601
	// ErrMissingTxn missing transaction error
	ErrMissingTxn uint16 = 20602
	// ErrUnresolvedConflict read transaction encounters unresolved data
	ErrUnresolvedConflict uint16 = 20603
	// ErrTxnError TxnError wrapper
	ErrTxnError uint16 = 20604
	// ErrTNShardNotFound DNShard not found, need to get the latest TN list from HAKeeper
	ErrTNShardNotFound  uint16 = 20605
	ErrShardNotReported uint16 = 20606
	// Generic TAE error
	ErrTAEError                   uint16 = 20607
	ErrTAERead                    uint16 = 20608
	ErrRpcError                   uint16 = 20609
	ErrWaitTxn                    uint16 = 20610
	ErrTxnNotFound                uint16 = 20611
	ErrTxnNotActive               uint16 = 20612
	ErrTAEWrite                   uint16 = 20613
	ErrTAECommit                  uint16 = 20614
	ErrTAERollback                uint16 = 20615
	ErrTAEPrepare                 uint16 = 20616
	ErrTAEPossibleDuplicate       uint16 = 20617
	ErrTxnRWConflict              uint16 = 20618
	ErrTxnWWConflict              uint16 = 20619
	ErrNotFound                   uint16 = 20620
	ErrTxnInternal                uint16 = 20621
	ErrTxnReadConflict            uint16 = 20622
	ErrPrimaryKeyDuplicated       uint16 = 20623
	ErrAppendableObjectNotFound   uint16 = 20624
	ErrAppendableBlockNotFound    uint16 = 20625
	ErrTAEDebug                   uint16 = 20626
	ErrDuplicateKey               uint16 = 20627
	ErrTxnNeedRetry               uint16 = 20628
	ErrTAENeedRetry               uint16 = 20629
	ErrTxnCannotRetry             uint16 = 20630
	ErrTxnNeedRetryWithDefChanged uint16 = 20631
	ErrTxnStale                   uint16 = 20632
	// ErrRetryForCNRollingRestart rolling upgrade related, do not modify
	ErrRetryForCNRollingRestart uint16 = 20634
	// ErrNewTxnInCNRollingRestart rolling upgrade related, do not modify
	ErrNewTxnInCNRollingRestart  uint16 = 20635
	ErrPrevCheckpointNotFinished uint16 = 20636
	ErrCantDelGCChecker          uint16 = 20637
	ErrTxnUnknown                uint16 = 20638
	ErrTxnControl                uint16 = 20639
	ErrOfflineTxnWrite           uint16 = 20640
	// ErrSchedulerClosed scheduler has been closed, cannot schedule new jobs
	ErrSchedulerClosed uint16 = 20641

	// GC sync protection errors
	ErrGCIsRunning              uint16 = 20642
	ErrSyncProtectionNotFound   uint16 = 20643
	ErrSyncProtectionExists     uint16 = 20644
	ErrSyncProtectionMaxCount   uint16 = 20645
	ErrSyncProtectionSoftDelete uint16 = 20646
	ErrSyncProtectionInvalid    uint16 = 20647
	ErrSyncProtectionExpired    uint16 = 20648

	ErrCantExecuteInReadOnlyTransaction uint16 = 20650
	ErrCantChangeTxn                    uint16 = 20651

	// Group 7: lock service
	// ErrDeadLockDetected lockservice has detected a deadlock and should abort the transaction if it receives this error
	ErrDeadLockDetected uint16 = 20701
	// ErrLockTableBindChanged lockservice and lock table bind changed
	ErrLockTableBindChanged uint16 = 20702
	// ErrLockTableNotFound lock table not found on remote lock service instance
	ErrLockTableNotFound uint16 = 20703
	// ErrDeadlockCheckBusy deadlock busy error, cannot check deadlock.
	ErrDeadlockCheckBusy uint16 = 20704
	// ErrCannotCommitOrphan cannot commit orphan transaction
	ErrCannotCommitOrphan uint16 = 20705
	// ErrLockConflict lock operation conflict
	ErrLockConflict uint16 = 20706
	// ErrLockNeedUpgrade row level lock is too large that need upgrade to table level lock
	ErrLockNeedUpgrade uint16 = 20707
	// ErrCannotCommitOnInvalidCN cannot commit transaction on invalid CN
	ErrCannotCommitOnInvalidCN uint16 = 20708
	// ErrRemoteLockWaitTimeout remote lock owner-side wait timeout
	ErrRemoteLockWaitTimeout uint16 = 20709
	// ErrLockWaitTimeout a lock waiter exceeded its configured wait budget
	ErrLockWaitTimeout uint16 = 20710
	// ErrRemoteLockAdmissionExpired asks the source to renew its admission window.
	ErrRemoteLockAdmissionExpired uint16 = 20711
	// ErrForwardBindBusy means the coordinator did not start a cold lookup.
	ErrForwardBindBusy uint16 = 20712
	// ErrLockTableBindLookupTimeout means a binding RPC exhausted its own deadline.
	ErrLockTableBindLookupTimeout uint16 = 20713
	// ErrLockNowait indicates a NOWAIT locking read hit an immediate lock conflict.
	ErrLockNowait uint16 = 20714

	// Group 8: partition
	ErrPartitionFunctionIsNotAllowed       uint16 = 20801
	ErrWrongExprInPartitionFunc            uint16 = 20802
	ErrMultipleDefConstInListPart          uint16 = 20803
	ErrPartitionConstDomain                uint16 = 20804
	ErrFieldNotFoundPart                   uint16 = 20805
	ErrPartitionsMustBeDefined             uint16 = 20806
	ErrWrongTypeColumnValue                uint16 = 20807
	ErrValuesIsNotIntType                  uint16 = 20808
	ErrPartitionColumnList                 uint16 = 20809
	ErrSameNamePartition                   uint16 = 20810
	ErrTooManyPartitions                   uint16 = 20811
	ErrPartitionFuncNotAllowed             uint16 = 20812
	ErrFieldTypeNotAllowedAsPartitionField uint16 = 20813
	ErrPartitionNoTemporary                uint16 = 20814
	ErrBlobFieldInPartFunc                 uint16 = 20815
	ErrUniqueKeyNeedAllFieldsInPf          uint16 = 20816
	ErrPartitionMaxvalue                   uint16 = 20817
	ErrRangeNotIncreasing                  uint16 = 20818
	ErrCheckRecursiveLevel                 uint16 = 20819
	ErrSameNamePartitionField              uint16 = 20820
	ErrMaxvalueInValuesIn                  uint16 = 20821
	ErrRowSinglePartitionField             uint16 = 20822
	ErrTooManyPartitionFuncFields          uint16 = 20823
	ErrTooManyParameter                    uint16 = 20824
	ErrCteMemoryQuotaExceeded              uint16 = 20825
	ErrTooManyWindows                      uint16 = 20826
	ErrWindowNoSuchWindow                  uint16 = 20827
	ErrWindowCircularityInWindowGraph      uint16 = 20828
	ErrWindowNoChildPartitioning           uint16 = 20829
	ErrWindowNoInheritFrame                uint16 = 20830
	ErrWindowNoRedefineOrderBy             uint16 = 20831
	ErrWindowDuplicateName                 uint16 = 20832

	ErrOnlyOnRangeListPartition     uint16 = 20833
	ErrAddPartitionNoNewPartition   uint16 = 20834
	ErrCoalesceOnlyOnHashPartition  uint16 = 20835
	ErrCoalescePartitionNoPartition uint16 = 20836
	ErrDropLastPartition            uint16 = 20837
	ErrUnknownPartition             uint16 = 20838
	ErrPartitionRequiresValues      uint16 = 20839
	ErrPartitionWrongValues         uint16 = 20840

	// Group 9: streaming
	ErrUnsupportedOption   uint16 = 20901
	ErrInvalidValue        uint16 = 20902
	ErrLackOption          uint16 = 20903
	ErrDuplicateConnector  uint16 = 20904
	ErrUnsupportedDataType uint16 = 20905
	ErrTaskNotFound        uint16 = 20906

	// ErrCastWidthExceeded is returned by cast width-violation paths (DML
	// assignment / generated columns) when strict sql_mode rejects an
	// over-length CHAR/VARCHAR value. It maps to MySQL ER_DATA_TOO_LONG (1406),
	// the correct protocol code for this condition; the JDBC driver used by
	// mo-tester wraps it as java.sql.DataTruncation (prepending "Data
	// truncation: " to the message), which the BVT result files reflect.
	ErrCastWidthExceeded uint16 = 20907
	ErrSelectIntoRows    uint16 = 20908
	ErrSelectIntoColumns uint16 = 20909
	ErrSecureFilePriv    uint16 = 20910

	// Group 10: skip list
	ErrKeyAlreadyExists uint16 = 21001
	ErrArenaFull        uint16 = 21002

	// Group 11: sharding
	ErrReplicaNotFound uint16 = 21101
	ErrReplicaNotMatch uint16 = 21102

	// Group 12: The error code that rarely appears
	ErrTooLargeObjectSize uint16 = 22001

	// Group 13: CDC
	ErrStaleRead        uint16 = 22101
	ErrNoWatermarkFound uint16 = 22102

	// Group 14: TaskService
	ErrExecutorRunning uint16 = 22201

	// Group 15: Vector Search
	ErrVectorNeedRetryWithPreMode uint16 = 22301
	// Group 16: CCPR
	ErrCCPRReadOnly uint16 = 22401

	// ErrEnd, the max value of MOErrorCode
	ErrEnd uint16 = 65535
)

type moErrorMsgItem struct {
	mysqlCode        uint16
	sqlStates        []string
	errorMsgOrFormat string
}

const invalidTypeForJSONMessage = "Invalid data type for JSON data in argument %d to function %s; a JSON string or JSON type is required."

var errorMsgRefer = map[uint16]moErrorMsgItem{
	// OK code not in this table.  They do not have a mysql code, as
	// they are OK -- should not leak back to client.

	// Info
	ErrInfo:     {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "info: %s"},
	ErrLoadInfo: {ER_LOAD_INFO, []string{MySQLDefaultSqlState}, "load info: %d, %d, %d, %d, %d"},

	// Warn
	ErrWarn:              {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "warning: %s"},
	ErrWarnDataTruncated: {WARN_DATA_TRUNCATED, []string{MySQLDefaultSqlState}, "warning: data truncated"},

	// Group 1: Internal errors
	ErrStart:                       {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "internal error: error code start"},
	ErrInternal:                    {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "internal error: %s"},
	ErrNYI:                         {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s is not yet implemented"},
	ErrOOM:                         {ER_ENGINE_OUT_OF_MEMORY, []string{MySQLDefaultSqlState}, "error: out of memory"},
	ErrQueryInterrupted:            {ER_QUERY_INTERRUPTED, []string{"70100"}, "query interrupted"},
	ErrNotSupported:                {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "not supported: %s"},
	ErrRemoteDispatchNotRegistered: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "remote dispatch receiver %s is not registered yet"},
	ErrMPoolCapacity:               {ER_ENGINE_OUT_OF_MEMORY, []string{MySQLDefaultSqlState}, "mpool physical capacity exceeded: %s"},
	ErrQueryTimeout:                {ER_QUERY_TIMEOUT, []string{MySQLDefaultSqlState}, "Query execution was interrupted, maximum statement execution time exceeded"},

	// Group 2: numeric
	ErrDivByZero:                   {ER_DIVISION_BY_ZERO, []string{"22012"}, "division by zero"},
	ErrOutOfRange:                  {ER_DATA_OUT_OF_RANGE, []string{"22003"}, "data out of range: data type %s, %s"},
	ErrDataTruncated:               {ER_DATA_TOO_LONG, []string{"22001"}, "data truncated: data type %s, %s"},
	ErrGroupConcatCut:              {ER_CUT_VALUE_GROUP_CONCAT, []string{"HY000"}, "Row %d was cut by GROUP_CONCAT()"},
	ErrEnumSetValueTruncated:       {WARN_DATA_TRUNCATED, []string{"01000"}, "%s"},
	ErrSelectIntoRows:              {ER_TOO_MANY_ROWS, []string{"42000"}, "Result consisted of more than one row"},
	ErrSecureFilePriv:              {ER_OPTION_PREVENTS_STATEMENT, []string{MySQLDefaultSqlState}, "The server is running with the --secure-file-priv option so it cannot execute this statement"},
	ErrSelectIntoColumns:           {ER_WRONG_NUMBER_OF_COLUMNS_IN_SELECT, []string{"21000"}, "The used SELECT statements have a different number of columns"},
	ErrCastWidthExceeded:           {ER_DATA_TOO_LONG, []string{"22001"}, "%s"},
	ErrInvalidArg:                  {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid argument %s, bad value %s"},
	ErrTruncatedWrongValue:         {ER_TRUNCATED_WRONG_VALUE, []string{"22007"}, "Truncated incorrect %-.64s value: '%-.128s'"},
	ErrTruncatedWrongValueForField: {ER_TRUNCATED_WRONG_VALUE_FOR_FIELD, []string{MySQLDefaultSqlState}, "truncated type %s value %s for column %s, %d"},
	ErrTooBigPrecision:             {ER_TOO_BIG_PRECISION, []string{"42000", "S1009"}, "Too-big precision %d specified for '%-.192s'. Maximum is %d."},
	ErrRegexpIllegalArgument:       {ER_REGEXP_ILLEGAL_ARGUMENT, []string{MySQLDefaultSqlState}, "Illegal argument to a regular expression."},

	// Group 3: invalid input
	ErrLocalInfileDisabled:   {ER_CLIENT_LOCAL_FILES_DISABLED, []string{"42000"}, "Loading local data is disabled; this must be enabled on both the client and server sides"},
	ErrUnsupportedPS:         {ER_UNSUPPORTED_PS, []string{MySQLDefaultSqlState}, "This command is not supported in the prepared statement protocol yet"},
	ErrBadNullError:          {ER_BAD_NULL_ERROR, []string{"23000"}, "Column '%-.192s' cannot be null"},
	ErrGeneratedColumnValue:  {ER_NON_DEFAULT_VALUE_FOR_GENERATED_COLUMN, []string{"HY000"}, "The value specified for generated column '%s' in table '%s' is not allowed."},
	ErrUngroupedColumn:       {ER_WRONG_FIELD_WITH_GROUP, []string{"42000"}, "SQL syntax error: column %q must appear in the GROUP BY clause or be used in an aggregate function"},
	ErrAggregateWithoutGroup: {ER_MIX_OF_GROUP_FUNC_AND_FIELDS, []string{"42000"}, "SQL syntax error: column %q must appear in the GROUP BY clause or be used in an aggregate function"},

	ErrBadConfig:            {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid configuration: %s"},
	ErrInvalidInput:         {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid input: %s"},
	ErrDupValueInType:       {ER_DUPLICATED_VALUE_IN_TYPE, []string{MySQLDefaultSqlState}, "Column '%-.100s' has duplicated value '%-.64s' in %s"},
	ErrSyntaxError:          {ER_SYNTAX_ERROR, []string{"42000"}, "SQL syntax error: %s"},
	ErrParseError:           {ER_PARSE_ERROR, []string{"42000"}, "SQL parser error: %s"},
	ErrConstraintViolation:  {ER_CHECK_CONSTRAINT_VIOLATED, []string{MySQLDefaultSqlState}, "constraint violation: %s"},
	ErrDuplicate:            {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "tae data: duplicate"},
	ErrRoleGrantedToSelf:    {ER_ROLE_GRANTED_TO_ITSELF, []string{MySQLDefaultSqlState}, "cannot grant role %s to %s"},
	ErrDuplicateEntry:       {ER_DUP_ENTRY, []string{"23000"}, "Duplicate entry '%s' for key '%s'"},
	ErrWrongValueCountOnRow: {ER_WRONG_VALUE_COUNT_ON_ROW, []string{"21S01"}, "Column count doesn't match value count at row %d"},
	ErrBadFieldError:        {ER_BAD_FIELD_ERROR, []string{"42S22"}, "Unknown column '%s' in '%s'"},
	ErrWrongDatetimeSpec:    {ER_WRONG_DATETIME_SPEC, []string{MySQLDefaultSqlState}, "wrong date/time format specifier: %s"},
	ErrUpgrateError:         {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "CN upgrade table or view '%s.%s' under tenant '%s:%d' reports error: %s"},
	ErrUnsupportedDML:       {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "unsupported DML: %s"},
	ErrOperandColumns:       {ER_OPERAND_COLUMNS, []string{"21000"}, "Operand should contain %d column(s)"},
	ErrSubqueryNo1Row:       {ER_SUBQUERY_NO_1_ROW, []string{"21000"}, "Subquery returns more than 1 row"},
	ErrInvalidTypeForJSON:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, invalidTypeForJSONMessage},
	ErrCannotConvertString:  {ER_CANNOT_CONVERT_STRING, []string{MySQLDefaultSqlState}, "Cannot convert string '%.64s' from %s to %s"},

	ErrIllegalMixOfCollations: {ER_CANT_AGGREGATE_2COLLATIONS, []string{MySQLDefaultSqlState}, "Illegal mix of collations (%s,%s) and (%s,%s) for operation '%s'"},

	ErrUnknownStmtHandler:   {ER_UNKNOWN_STMT_HANDLER, []string{MySQLDefaultSqlState}, "Unknown prepared statement handler (%s) given to %s"},
	ErrViewWrongList:        {ER_VIEW_WRONG_LIST, []string{MySQLDefaultSqlState}, "In definition of view, derived table or common table expression, SELECT list and column names list have different column counts"},
	ErrWrongArguments:       {ER_WRONG_ARGUMENTS, []string{MySQLDefaultSqlState}, "Incorrect arguments to %s"},
	ErrDerivedMustHaveAlias: {ER_DERIVED_MUST_HAVE_ALIAS, []string{"42000"}, "Every derived table must have its own alias"},
	ErrWrongUsage:           {ER_WRONG_USAGE, []string{MySQLDefaultSqlState}, "Incorrect usage of %s and %s"},
	ErrUpdateTableUsed:      {ER_UPDATE_TABLE_USED, []string{MySQLDefaultSqlState}, "You can't specify target table '%-.192s' for update in FROM clause"},
	ErrWindowInvalidUse:     {ER_WINDOW_INVALID_WINDOW_FUNC_USE, []string{"HY000"}, "You cannot use the window function '%s' in this context"},
	ErrViewSelectTmpTable:   {ER_VIEW_SELECT_TMPTABLE, []string{MySQLDefaultSqlState}, "View's SELECT refers to a temporary table '%-.192s'"},

	ErrWrongParamCountToNativeFct: {ER_WRONG_PARAMCOUNT_TO_NATIVE_FCT, []string{"42000"}, "Incorrect parameter count in the call to native function '%-.192s'"},
	ErrAESInvalidIV:               {ER_AES_INVALID_IV, []string{"HY000"}, "The initialization vector supplied to %s is too short. Must be at least %d bytes long"},

	ErrUnknownCharacterSet:      {ER_UNKNOWN_CHARACTER_SET, []string{"42000"}, "Unknown character set: '%-.64s'"},
	ErrUnknownCollation:         {ER_UNKNOWN_COLLATION, []string{"HY000"}, "Unknown collation: '%-.64s'"},
	ErrCollationCharsetMismatch: {ER_COLLATION_CHARSET_MISMATCH, []string{"42000"}, "COLLATION '%s' is not valid for CHARACTER SET '%s'"},
	ErrWrongValueForVar:         {ER_WRONG_VALUE_FOR_VAR, []string{"42000"}, "Variable '%-.64s' can't be set to the value of '%-.200s'"},

	ErrInvalidTypeForJSONParam:  {ER_INVALID_TYPE_FOR_JSON, []string{"22032"}, invalidTypeForJSONMessage},
	ErrInvalidJSONCharset:       {ER_INVALID_JSON_CHARSET, []string{"22032"}, "Cannot create a JSON value from a string with CHARACTER SET '%s'."},
	ErrInvalidJSONTextInParam:   {ER_INVALID_JSON_TEXT_IN_PARAM, []string{"22032"}, "Invalid JSON text in argument %d to function %s: invalid JSON document."},
	ErrInvalidJSONPath:          {ER_INVALID_JSON_PATH, []string{"42000"}, "Invalid JSON path expression."},
	ErrInvalidJSONPathArrayCell: {ER_INVALID_JSON_PATH_ARRAY_CELL, []string{"42000"}, "A path expression is not a path to a cell in an array."},
	ErrJSONTable:                {ER_INVALID_JSON_VALUE_FOR_CAST, []string{"22018"}, "%s"},
	ErrInvalidJSONPathWildcard:  {ER_INVALID_JSON_PATH_WILDCARD, []string{"42000"}, "In this situation, path expressions may not contain the * and ** tokens or an array range."},
	ErrJSONDocumentNullKey:      {ER_JSON_DOCUMENT_NULL_KEY, []string{"22032"}, "JSON documents may not contain NULL member names."},
	ErrJSONVacuousPath:          {ER_JSON_VACUOUS_PATH, []string{"42000"}, "The path expression '$' is not allowed in this context."},
	ErrJSONBadOneOrAllArg:       {ER_JSON_BAD_ONE_OR_ALL_ARG, []string{"42000"}, "The oneOrAll argument to %s may take these values: 'one' or 'all'."},

	// Group 4: unexpected state or file io error
	ErrInvalidState:                             {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid state %s"},
	ErrLogServiceNotReady:                       {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "log service not ready"},
	ErrBadDB:                                    {ER_BAD_DB_ERROR, []string{"42000"}, "Unknown database %s"},
	ErrNoSuchTable:                              {ER_NO_SUCH_TABLE, []string{"42S02"}, "no such table %s.%s"},
	ErrDropNonExistsTable:                       {ER_BAD_TABLE_ERROR, []string{"42S02"}, "Unknown table '%-.129s'"},
	ErrNoSuchSequence:                           {ER_NO_SUCH_TABLE, []string{"42S02"}, "no such sequence %s.%s"},
	ErrEmptyVector:                              {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "empty vector"},
	ErrFileNotFound:                             {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "file %s is not found"},
	ErrFileAlreadyExists:                        {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "file %s already exists"},
	ErrUnexpectedEOF:                            {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "unexpected end of file %s"},
	ErrEmptyRange:                               {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "empty range of file %s"},
	ErrSizeNotMatch:                             {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "file %s size does not match"},
	ErrNoProgress:                               {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "file %s has no io progress"},
	ErrInvalidPath:                              {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid file path %s"},
	ErrShortWrite:                               {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "file %s io short write"},
	ErrInvalidWrite:                             {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "file %s io invalid write"},
	ErrShortBuffer:                              {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "file %s io short buffer"},
	ErrNoDB:                                     {ER_NO_DB_ERROR, []string{"3D000"}, "No database selected"},
	ErrNoWorkingStore:                           {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "no working store"},
	ErrNoHAKeeper:                               {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "cannot locate ha keeper"},
	ErrInvalidTruncateLsn:                       {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid truncate lsn, shard %d already truncated to %d"},
	ErrNotLeaseHolder:                           {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "not lease holder, current lease holder ID %d"},
	ErrDBAlreadyExists:                          {ER_DB_CREATE_EXISTS, []string{MySQLDefaultSqlState}, "database %s already exists"},
	ErrTableAlreadyExists:                       {ER_TABLE_EXISTS_ERROR, []string{"42S01"}, "table %s already exists"},
	ErrFunctionAlreadyExists:                    {ER_UDF_ALREADY_EXISTS, []string{MySQLDefaultSqlState}, "function %s already exists"},
	ErrProcedureAlreadyExists:                   {ER_UDF_ALREADY_EXISTS, []string{MySQLDefaultSqlState}, "procedure %s already exists"},
	ErrDropNonExistsFunction:                    {ER_CANT_FIND_UDF, []string{MySQLDefaultSqlState}, "function %s doesn't exist"},
	ErrNoService:                                {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "service %s not found"},
	ErrDupServiceName:                           {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "duplicate service name %s"},
	ErrWrongService:                             {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "wrong service, expecting %s, got %s"},
	ErrBadS3Config:                              {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "bad s3 config: %s"},
	ErrBadView:                                  {ER_VIEW_INVALID, []string{MySQLDefaultSqlState}, "invalid view '%s.%s'"},
	ErrInvalidTask:                              {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid task, task runner %s, id %d"},
	ErrInvalidServiceIndex:                      {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid service idx %d"},
	ErrDragonboatTimeout:                        {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDragonboatTimeoutTooSmall:                {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDragonboatInvalidDeadline:                {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDragonboatRejected:                       {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDragonboatInvalidPayloadSize:             {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDragonboatShardNotReady:                  {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDragonboatSystemClosed:                   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDragonboatInvalidRange:                   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDragonboatShardNotFound:                  {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDragonboatOtherSystemError:               {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "%s"},
	ErrDropNonExistsDB:                          {ER_DB_DROP_EXISTS, []string{MySQLDefaultSqlState}, "Can't drop database '%s'; database doesn't exist"},
	ErrResultFileNotFound:                       {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "query id %s not found"},
	ErrNoConfig:                                 {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "no configure: %s"},
	ErrTooManyFields:                            {ER_TOO_MANY_FIELDS, []string{MySQLDefaultSqlState}, "Too many columns"},
	ErrDupFieldName:                             {ER_DUP_FIELDNAME, []string{"42S21"}, "Duplicate column name '%-.192s'"},
	ErrMultiplePriKey:                           {ER_MULTIPLE_PRI_KEY, []string{"42000"}, "Multiple primary key defined"},
	ErrTooManyKeys:                              {ER_TOO_MANY_KEYS, []string{"42000"}, "Too many keys specified; max %d keys allowed"},
	ErrTooManyKeyParts:                          {ER_TOO_MANY_KEY_PARTS, []string{"42000"}, "Too many key parts specified; max %d parts allowed"},
	ErrWrongColumnName:                          {ER_WRONG_COLUMN_NAME, []string{"42000"}, "Incorrect column name '%-.100s'"},
	ErrWrongNameForIndex:                        {ER_WRONG_NAME_FOR_INDEX, []string{"42000"}, "Incorrect index name '%-.100s'"},
	ErrInvalidDefault:                           {ER_INVALID_DEFAULT, []string{"42000"}, "Invalid default value for '%-.192s'"},
	ErrDropIndexNeededInForeignKey:              {ER_DROP_INDEX_FK, []string{MySQLDefaultSqlState}, "Cannot drop index '%-.192s': needed in a foreign key constraint"},
	ErrFKIncompatibleColumns:                    {ER_FK_INCOMPATIBLE_COLUMNS, []string{MySQLDefaultSqlState}, "Referencing column '%s' and referenced column '%s' in foreign key constraint '%s' are incompatible."},
	ErrForeignKeyColumnCannotChangeChild:        {ER_FK_COLUMN_CANNOT_CHANGE_CHILD, []string{MySQLDefaultSqlState}, "Cannot change column '%-.192s': used in a foreign key constraint '%-.192s' of table '%-.192s'"},
	ErrForeignKeyColumnCannotChange:             {ER_FK_COLUMN_CANNOT_CHANGE, []string{MySQLDefaultSqlState}, "Cannot change column '%-.192s': used in a foreign key constraint '%-.192s'"},
	ErrForeignKeyOnPartitioned:                  {ER_FOREIGN_KEY_ON_PARTITIONED, []string{MySQLDefaultSqlState}, "Foreign keys are not yet supported in conjunction with partitioning"},
	ErrKeyColumnDoesNotExist:                    {ER_KEY_COLUMN_DOES_NOT_EXIST, []string{"42000"}, "Key column '%-.192s' doesn't exist in table"},
	ErrKeyDoesNotExist:                          {ER_KEY_DOES_NOT_EXIST, []string{"42000"}, "Key '%-.192s' doesn't exist in table '%-.192s'"},
	ErrCantDropFieldOrKey:                       {ER_CANT_DROP_FIELD_OR_KEY, []string{"42000"}, "Can't DROP '%-.192s'; check that column/key exists"},
	ErrTableMustHaveColumns:                     {ER_TABLE_MUST_HAVE_COLUMNS, []string{"42000"}, "A table must have at least 1 column"},
	ErrCantRemoveAllFields:                      {ER_CANT_REMOVE_ALL_FIELDS, []string{"42000"}, "You can't delete all columns with ALTER TABLE; use DROP TABLE instead"},
	ErrTruncateIllegalFK:                        {ER_TRUNCATE_ILLEGAL_FK, []string{"42000"}, "Cannot truncate a table referenced in a foreign key constraint ('%s')"},
	ErrFkColumnCannotDrop:                       {ER_FK_COLUMN_CANNOT_DROP, []string{MySQLDefaultSqlState}, "Cannot drop column '%-.192s': needed in a foreign key constraint '%-.192s'"},
	ErrFkColumnCannotDropChild:                  {ER_FK_COLUMN_CANNOT_DROP_CHILD, []string{MySQLDefaultSqlState}, "Cannot drop column '%-.192s': needed in a foreign key constraint '%-.192s' of table '%-.192s'"},
	ErrDependentByPartitionFunction:             {ER_DEPENDENT_BY_PARTITION_FUNC, []string{MySQLDefaultSqlState}, "Column '%s' has a partitioning function dependency and cannot be dropped or renamed"},
	ErrAlterOperationNotSupportedReasonFkRename: {ER_ALTER_OPERATION_NOT_SUPPORTED_REASON_FK_RENAME, []string{MySQLDefaultSqlState}, "Columns participating in a foreign key are renamed"},
	ErrPrimaryCantHaveNull:                      {ER_PRIMARY_CANT_HAVE_NULL, []string{"42000"}, "All parts of a PRIMARY KEY must be NOT NULL; if you need NULL in a key, use UNIQUE instead"},
	ErrPartitionMgmtOnNonpartitioned:            {ER_PARTITION_MGMT_ON_NONPARTITIONED, []string{MySQLDefaultSqlState}, "Partition management on a not partitioned table is not possible"},
	ErrFKRowIsReferenced:                        {ER_ROW_IS_REFERENCED_2, []string{"23000"}, "Cannot delete or update a parent row: a foreign key constraint fails"},
	ErrDuplicateKeyName:                         {ER_DUP_KEYNAME, []string{"42000"}, "Duplicate foreign key constraint name '%-.192s'"},
	ErrFKNoReferencedRow2:                       {ER_NO_REFERENCED_ROW_2, []string{"23000"}, "Cannot add or update a child row: a foreign key constraint fails"},
	ErrBlobCantHaveDefault:                      {ER_BLOB_CANT_HAVE_DEFAULT, []string{"42000"}, "BLOB, TEXT, GEOMETRY or JSON column '%-.192s' can't have a default value"},
	ErrTableMustHaveAVisibleColumn:              {ER_TABLE_MUST_HAVE_A_VISIBLE_COLUMN, []string{MySQLDefaultSqlState}, "A table must have at least one visible column."},
	ErrMaxPreparedStmtCountReached:              {ER_MAX_PREPARED_STMT_COUNT_REACHED, []string{"42000"}, "Can't create more than max_prepared_stmt_count statements (current value: %d)"},
	ErrCheckConstraintNotFound:                  {ER_CHECK_CONSTRAINT_NOT_FOUND, []string{MySQLDefaultSqlState}, "Check constraint '%-.192s' is not found in the table."},

	// Group 5: rpc errors
	ErrRPCTimeout:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "rpc timeout"},
	ErrClientClosed: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "rpc client closed"},
	ErrBackendClosed: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState},
		"backend connection closed"},
	ErrStreamClosed:         {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "rpc stream closed"},
	ErrNoAvailableBackend:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "no available backend"},
	ErrBackendCannotConnect: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "cannot connect to backend: %v"},
	ErrServiceUnavailable:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "service unavailable: %s"},
	ErrConnectionReset:      {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "connection reset by peer"},
	ErrAllCNServersBusy:     {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "all CN servers are busy, possibly due to too many active transactions"},

	// Group 6: txn
	ErrTxnClosed:                  {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "the transaction %s has been committed or aborted"},
	ErrTxnWriteConflict:           {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn write conflict %s"},
	ErrMissingTxn:                 {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "missing txn"},
	ErrUnresolvedConflict:         {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "unresolved conflict"},
	ErrTxnError:                   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "transaction error: %s"},
	ErrTNShardNotFound:            {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "dn shard uuid %s, id %d not found"},
	ErrShardNotReported:           {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "dn shard uuid %s, id %d not reported"},
	ErrTAEError:                   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "tae error %s"},
	ErrTAERead:                    {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "tae read error"},
	ErrRpcError:                   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "rpc error"},
	ErrWaitTxn:                    {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn wait error"},
	ErrTxnNotFound:                {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn not found"},
	ErrTxnNotActive:               {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn not active, state %s"},
	ErrTAEWrite:                   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "tae write error"},
	ErrTAECommit:                  {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "tae commit error %s"},
	ErrTAERollback:                {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "tae rollback error %s"},
	ErrTAEPrepare:                 {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "tae prepare error %s"},
	ErrTAEPossibleDuplicate:       {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "tae possible duplicate"},
	ErrTxnRWConflict:              {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "r-w conflict"},
	ErrTxnWWConflict:              {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "w-w conflict"},
	ErrNotFound:                   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "not found"},
	ErrTxnInternal:                {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn internal error"},
	ErrTxnReadConflict:            {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn read conflict %s"},
	ErrPrimaryKeyDuplicated:       {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "duplicated primary key %v"},
	ErrAppendableObjectNotFound:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "appendable Object not found"},
	ErrAppendableBlockNotFound:    {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "appendable block not found"},
	ErrDuplicateKey:               {ER_DUP_KEYNAME, []string{"42000"}, "duplicate key name '%s'"},
	ErrTxnNeedRetry:               {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn need retry in rc mode"},
	ErrTAENeedRetry:               {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "tae need retry"},
	ErrTxnCannotRetry:             {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn s3 writes can not retry in rc mode"},
	ErrTxnNeedRetryWithDefChanged: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn need retry in rc mode, def changed"},
	ErrTxnStale:                   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn is stale: timestamp is too small"},
	ErrRetryForCNRollingRestart:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "retry for CN rolling restart"},
	ErrNewTxnInCNRollingRestart:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "new txn in CN rolling restart"},
	ErrPrevCheckpointNotFinished:  {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "prev checkpoint not finished"},
	ErrCantCompileForPrepare:      {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "can not compile for prepare"},
	ErrCantDelGCChecker:           {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "can't delete gc checker"},
	ErrTxnUnknown:                 {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn commit status is unknown: %s"},
	ErrTxnControl:                 {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "txn control error: %s"},
	ErrOfflineTxnWrite:            {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "write offline txn: %s"},
	ErrSchedulerClosed:            {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "scheduler closed"},

	// GC sync protection errors
	ErrGCIsRunning:              {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "GC is running, please retry later"},
	ErrSyncProtectionNotFound:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "sync protection not found: %s"},
	ErrSyncProtectionExists:     {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "sync protection already exists: %s"},
	ErrSyncProtectionMaxCount:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "sync protection max count reached: %d"},
	ErrSyncProtectionSoftDelete: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "sync protection is soft deleted: %s"},
	ErrSyncProtectionInvalid:    {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid sync protection request"},
	ErrSyncProtectionExpired:    {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "sync protection expired: job %s validTS %d < prepareTS %d"},

	ErrCantExecuteInReadOnlyTransaction: {ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION, []string{"25006"}, "Cannot execute statement in a READ ONLY transaction."},
	ErrCantChangeTxn:                    {ER_CANT_CHANGE_TX_CHARACTERISTICS, []string{"25001"}, "Transaction characteristics can't be changed while a transaction is in progress"},

	// Group 7: lock service
	ErrDeadLockDetected:           {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "deadlock detected"},
	ErrLockTableBindChanged:       {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "lock table bind changed"},
	ErrLockTableNotFound:          {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "lock table not found on remote lock service"},
	ErrDeadlockCheckBusy:          {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "deadlock check is busy"},
	ErrCannotCommitOrphan:         {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "cannot commit a orphan transaction"},
	ErrLockConflict:               {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "lock options conflict, wait policy is fast fail"},
	ErrLockNeedUpgrade:            {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "row level lock is too large that need upgrade to table level lock"},
	ErrCannotCommitOnInvalidCN:    {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "cannot commit a orphan transaction on invalid cn"},
	ErrRemoteLockAdmissionExpired: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "remote lock admission expired"},
	ErrRemoteLockWaitTimeout:      {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "remote lock wait timeout"},
	ErrLockWaitTimeout:            {ER_LOCK_WAIT_TIMEOUT, []string{MySQLDefaultSqlState}, "Lock wait timeout exceeded; try restarting transaction"},
	ErrForwardBindBusy:            {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "coordinator is busy resolving forwarded lock bindings"},
	ErrLockTableBindLookupTimeout: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "lock table binding lookup timed out"},
	ErrLockNowait:                 {ER_LOCK_NOWAIT, []string{"HY000"}, "Statement aborted because lock(s) could not be acquired immediately and NOWAIT is set."},

	// Group 8: partition
	ErrPartitionFunctionIsNotAllowed:       {ER_PARTITION_FUNCTION_IS_NOT_ALLOWED, []string{MySQLDefaultSqlState}, "This partition function is not allowed"},
	ErrWrongExprInPartitionFunc:            {ER_WRONG_EXPR_IN_PARTITION_FUNC_ERROR, []string{MySQLDefaultSqlState}, "Constant, random or timezone-dependent expressions in (sub)partitioning function are not allowed"},
	ErrMultipleDefConstInListPart:          {ER_MULTIPLE_DEF_CONST_IN_LIST_PART_ERROR, []string{MySQLDefaultSqlState}, "Multiple definition of same constant in list partitioning"},
	ErrPartitionConstDomain:                {ER_PARTITION_CONST_DOMAIN_ERROR, []string{MySQLDefaultSqlState}, "Partition constant is out of partition function domain"},
	ErrFieldNotFoundPart:                   {ER_FIELD_NOT_FOUND_PART_ERROR, []string{MySQLDefaultSqlState}, "Field in list of fields for partition function not found in table"},
	ErrPartitionsMustBeDefined:             {ER_PARTITIONS_MUST_BE_DEFINED_ERROR, []string{MySQLDefaultSqlState}, "For %-.64s partitions each partition must be defined"},
	ErrWrongTypeColumnValue:                {ER_WRONG_TYPE_COLUMN_VALUE_ERROR, []string{MySQLDefaultSqlState}, "Partition column values of incorrect type"},
	ErrValuesIsNotIntType:                  {ER_VALUES_IS_NOT_INT_TYPE_ERROR, []string{MySQLDefaultSqlState}, "VALUES value for partition '%-.64s' must have type INT"},
	ErrPartitionColumnList:                 {ER_PARTITION_COLUMN_LIST_ERROR, []string{MySQLDefaultSqlState}, "Inconsistency in usage of column lists for partitioning"},
	ErrSameNamePartition:                   {ER_SAME_NAME_PARTITION, []string{MySQLDefaultSqlState}, "Duplicate partition name %-.192s"},
	ErrTooManyPartitions:                   {ER_TOO_MANY_PARTITIONS_ERROR, []string{MySQLDefaultSqlState}, "Too many partitions (including subpartitions) were defined"},
	ErrPartitionFuncNotAllowed:             {ER_PARTITION_FUNC_NOT_ALLOWED_ERROR, []string{MySQLDefaultSqlState}, "The %-.192s function returns the wrong type"},
	ErrFieldTypeNotAllowedAsPartitionField: {ER_FIELD_TYPE_NOT_ALLOWED_AS_PARTITION_FIELD, []string{MySQLDefaultSqlState}, "Field '%-.192s' is of a not allowed type for this type of partitioning"},
	ErrPartitionNoTemporary:                {ER_PARTITION_NO_TEMPORARY, []string{MySQLDefaultSqlState}, "Cannot create temporary table with partitions"},
	ErrBlobFieldInPartFunc:                 {ER_BLOB_FIELD_IN_PART_FUNC_ERROR, []string{MySQLDefaultSqlState}, "A BLOB field is not allowed in partition function"},
	ErrUniqueKeyNeedAllFieldsInPf:          {ER_UNIQUE_KEY_NEED_ALL_FIELDS_IN_PF, []string{MySQLDefaultSqlState}, "A %-.192s must include all columns in the table's partitioning function"},
	ErrPartitionMaxvalue:                   {ER_PARTITION_MAXVALUE_ERROR, []string{MySQLDefaultSqlState}, "MAXVALUE can only be used in last partition definition"},
	ErrRangeNotIncreasing:                  {ER_RANGE_NOT_INCREASING_ERROR, []string{MySQLDefaultSqlState}, "VALUES LESS THAN value must be strictly increasing for each partition"},
	ErrCheckRecursiveLevel:                 {ER_CTE_MAX_RECURSION_DEPTH, []string{MySQLDefaultSqlState}, "recursive level out of range"},
	ErrSameNamePartitionField:              {ER_SAME_NAME_PARTITION_FIELD, []string{MySQLDefaultSqlState}, "Duplicate partition field name '%-.192s'"},
	ErrMaxvalueInValuesIn:                  {ER_MAXVALUE_IN_VALUES_IN, []string{MySQLDefaultSqlState}, "Cannot use MAXVALUE as value in VALUES IN"},
	ErrRowSinglePartitionField:             {ER_ROW_SINGLE_PARTITION_FIELD_ERROR, []string{MySQLDefaultSqlState}, "Row expressions in VALUES IN only allowed for multi-field column partitioning"},
	ErrTooManyPartitionFuncFields:          {ER_TOO_MANY_PARTITION_FUNC_FIELDS_ERROR, []string{MySQLDefaultSqlState}, "Too many fields in '%-.192s'"},
	ErrTooManyParameter:                    {ER_PS_MANY_PARAM, []string{MySQLDefaultSqlState}, "Prepared statement contains too many placeholders"},
	ErrCteMemoryQuotaExceeded:              {ErrCteMemoryQuotaExceeded, []string{MySQLDefaultSqlState}, "recursive CTE memory quota exceeded on this CN: projected %d bytes, query limit %d bytes; increase @@cte_max_memory_bytes or rewrite the query to converge"},
	ErrTooManyWindows:                      {ER_TOO_MANY_WINDOWS, []string{MySQLDefaultSqlState}, "Too many windows in SELECT: %d. Maximum allowed is %d. Use named windows to share windows between window functions."},
	ErrWindowNoSuchWindow:                  {ER_WINDOW_NO_SUCH_WINDOW, []string{MySQLDefaultSqlState}, "Window name '%s' is not defined."},
	ErrWindowCircularityInWindowGraph:      {ER_WINDOW_CIRCULARITY_IN_WINDOW_GRAPH, []string{MySQLDefaultSqlState}, "There is a circularity in the window dependency graph."},
	ErrWindowNoChildPartitioning:           {ER_WINDOW_NO_CHILD_PARTITIONING, []string{MySQLDefaultSqlState}, "A window which depends on another cannot define partitioning."},
	ErrWindowNoInheritFrame:                {ER_WINDOW_NO_INHERIT_FRAME, []string{MySQLDefaultSqlState}, "Window '%s' has a frame definition, so cannot be referenced by another window."},
	ErrWindowNoRedefineOrderBy:             {ER_WINDOW_NO_REDEFINE_ORDER_BY, []string{MySQLDefaultSqlState}, "Window '%s' cannot inherit '%s' since both contain an ORDER BY clause."},
	ErrWindowDuplicateName:                 {ER_WINDOW_DUPLICATE_NAME, []string{MySQLDefaultSqlState}, "Window '%s' is defined twice."},

	ErrOnlyOnRangeListPartition:     {ER_ONLY_ON_RANGE_LIST_PARTITION, []string{MySQLDefaultSqlState}, "%s PARTITION can only be used on RANGE/LIST partitions"},
	ErrAddPartitionNoNewPartition:   {ER_ADD_PARTITION_NO_NEW_PARTITION, []string{MySQLDefaultSqlState}, "At least one partition must be added"},
	ErrCoalesceOnlyOnHashPartition:  {ER_COALESCE_ONLY_ON_HASH_PARTITION, []string{MySQLDefaultSqlState}, "COALESCE PARTITION can only be used on HASH/KEY partitions"},
	ErrCoalescePartitionNoPartition: {ER_COALESCE_PARTITION_NO_PARTITION, []string{MySQLDefaultSqlState}, "At least one partition must be coalesced"},
	ErrUnknownPartition:             {ER_UNKNOWN_PARTITION, []string{MySQLDefaultSqlState}, "Unknown partition '%-.192s' in table '%-.192s'"},
	ErrPartitionRequiresValues:      {ER_PARTITION_REQUIRES_VALUES_ERROR, []string{MySQLDefaultSqlState}, "Syntax error: %s PARTITIONING requires definition of VALUES %s for each partition"},
	ErrPartitionWrongValues:         {ER_PARTITION_WRONG_VALUES_ERROR, []string{MySQLDefaultSqlState}, "Only %s PARTITIONING can use VALUES %s in partition definition"},
	ErrDropLastPartition:            {ER_DROP_LAST_PARTITION, []string{MySQLDefaultSqlState}, "Cannot remove all partitions, use DROP TABLE instead"},

	// Group 9: streaming
	ErrUnsupportedOption:   {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "unsupported option %s"},
	ErrInvalidValue:        {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "invalid value %s for option %s"},
	ErrLackOption:          {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "lack of option %s"},
	ErrDuplicateConnector:  {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "the connector for table %s already exists"},
	ErrUnsupportedDataType: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "unsupported data type %T"},
	ErrTaskNotFound:        {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "task with ID %d not found"},

	// Group 10: skip list
	ErrKeyAlreadyExists: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "record with this key already exists"},
	ErrArenaFull:        {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "allocation failed because arena is full"},

	// Group 11: sharding
	ErrReplicaNotFound: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "cannot find the shard replica %s"},
	ErrReplicaNotMatch: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "shard replica not match current %s, received %s"},

	// Group 12: The error code that rarely appears
	ErrTooLargeObjectSize: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "objectio: too large object size %d"},

	// Group 13: CDC
	ErrStaleRead:        {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "CDC handle: stale read, min TS is %v, receive %v"},
	ErrNoWatermarkFound: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "CDC task: no watermark found of table %s.%s"},

	// Group 14: Task Service
	ErrExecutorRunning: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "TaskService: executor %s is already running"},

	// Group 15: Vector Search
	ErrVectorNeedRetryWithPreMode: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "vector search need retry with pre mode"},

	// Group 16: CCPR
	ErrCCPRReadOnly: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "ccpr shared object is read-only"},

	// Group End: max value of MOErrorCode
	ErrEnd: {ER_UNKNOWN_ERROR, []string{MySQLDefaultSqlState}, "internal error: end of errcode code"},
}

func newError(ctx context.Context, code uint16, args ...any) *Error {
	var err *Error
	item, has := errorMsgRefer[code]
	if !has {
		panic(NewInternalErrorf(ctx, "not exist MOErrorCode: %d", code))
	}
	if len(args) == 0 {
		err = &Error{
			code:      code,
			mysqlCode: item.mysqlCode,
			message:   item.errorMsgOrFormat,
			sqlState:  item.sqlStates[0],
		}
	} else {
		err = &Error{
			code:      code,
			mysqlCode: item.mysqlCode,
			message:   fmt.Sprintf(item.errorMsgOrFormat, args...),
			sqlState:  item.sqlStates[0],
		}
	}
	_ = errutil.WithContextWithDepth(ctx, err, 2)
	return err
}

type Error struct {
	code      uint16
	mysqlCode uint16
	message   string
	sqlState  string
	detail    string
	txnFence  moerrpb.TxnFence
}

func (e *Error) Error() string {
	return e.Display()
}

func (e *Error) Detail() string {
	return e.detail
}

func (e *Error) Display() string {
	if len(e.detail) == 0 {
		return e.message
	}
	return fmt.Sprintf("%s: %s", e.message, e.detail)
}

func (e *Error) ErrorCode() uint16 {
	return e.code
}

func (e *Error) MySQLCode() uint16 {
	return e.mysqlCode
}

func (e *Error) SqlState() string {
	return e.sqlState
}

func (e *Error) SetDetail(detail string) {
	e.detail = detail
}

var _ encoding.BinaryMarshaler = new(Error)

func (e *Error) MarshalBinary() ([]byte, error) {
	ee := moerrpb.Error{
		Code:      e.code,
		MysqlCode: e.mysqlCode,
		Message:   e.message,
		SqlState:  e.sqlState,
		TxnFence:  e.txnFence,
	}
	data := make([]byte, ee.ProtoSize())
	if _, err := ee.MarshalToSizedBuffer(data); err != nil {
		return nil, ConvertGoError(Context(), err)
	}
	return data, nil
}

var _ encoding.BinaryUnmarshaler = new(Error)

func (e *Error) UnmarshalBinary(data []byte) error {
	var ee moerrpb.Error
	if err := ee.Unmarshal(data); err != nil {
		return ConvertGoError(Context(), err)
	}
	e.code = ee.Code
	e.mysqlCode = ee.MysqlCode
	e.message = ee.Message
	e.sqlState = ee.SqlState
	e.txnFence = ee.TxnFence
	return nil
}

// NewLockTableBindChangedForFencedTxnNoCtx marks an irreversible transaction
// fence while preserving the public lock-table-bind-changed error identity.
func NewLockTableBindChangedForFencedTxnNoCtx() *Error {
	err := NewLockTableBindChangedNoCtx()
	err.txnFence = moerrpb.TxnFence_FENCED
	return err
}

// IsLockTableBindChangedForFencedTxn distinguishes a fenced transaction from
// a transient lock table binding change.
func IsLockTableBindChangedForFencedTxn(err error) bool {
	e, ok := err.(*Error)
	return ok && e.code == ErrLockTableBindChanged && e.txnFence != moerrpb.TxnFence_NONE
}

// NewFencedTxnLockRejectedNoCtx marks a fence reply that proves this Lock
// request did not reach acquisition.
func NewFencedTxnLockRejectedNoCtx() *Error {
	err := NewLockTableBindChangedNoCtx()
	err.txnFence = moerrpb.TxnFence_REJECTED_BEFORE_LOCK
	return err
}

func IsFencedTxnLockRejected(err error) bool {
	e, ok := err.(*Error)
	return ok && e.code == ErrLockTableBindChanged && e.txnFence == moerrpb.TxnFence_REJECTED_BEFORE_LOCK
}

func IsMoErrCode(e error, rc uint16) bool {
	if e == nil {
		return rc == Ok
	}

	me, ok := e.(*Error)
	if !ok {
		// This is not a moerr
		return false
	}
	return me.code == rc
}

func GetMoErrCode(e error) (uint16, bool) {
	if e == nil {
		return 0, false
	}

	me, ok := e.(*Error)
	if !ok {
		return 0, false
	}

	return me.code, true
}

func IsSameMoErr(a error, b error) bool {
	if a == nil || b == nil {
		return false
	}

	var (
		ok     bool
		aa, bb *Error
	)

	if aa, ok = a.(*Error); !ok {
		return false
	}

	if bb, ok = b.(*Error); !ok {
		return false
	}

	return aa.code == bb.code
}

func DowncastError(e error) *Error {
	if err, ok := e.(*Error); ok {
		return err
	}
	return newError(Context(), ErrInternal, "downcast error failed: %v", e)

}

// ConvertPanicError converts a runtime panic to internal error.
func ConvertPanicError(ctx context.Context, v interface{}) *Error {
	if e, ok := v.(*Error); ok {
		err := &Error{
			code:      e.code,
			mysqlCode: e.mysqlCode,
			message:   e.message,
			sqlState:  e.sqlState,
			detail:    fmt.Sprintf("%s\n%+v", e.detail, stack.Callers(3)),
		}
		return err
	}
	return newError(ctx, ErrInternal, fmt.Sprintf("panic %v: %+v", v, stack.Callers(3)))
}

// ConvertGoError converts a go error into mo error.
// Note here we must return error, because nil error
// is the same as nil *Error -- Go strangeness.
func ConvertGoError(ctx context.Context, err error) error {
	// nil is nil
	if err == nil {
		return err
	}

	// already a moerr, return it as is
	if _, ok := err.(*Error); ok {
		return err
	}

	// Convert a few well known os/go error.
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		// if io.EOF reaches here, we believe it is not expected.
		return NewUnexpectedEOF(ctx, err.Error())
	}

	return NewInternalErrorf(ctx, "convert go error to mo error %v", err)
}

func (e *Error) Succeeded() bool {
	return e.code < OkMax
}

// IsRealError reports whether this code denotes a failure. moerr also carries
// codes that are not failures: the Ok signals below OkMax, the Info codes
// (ErrInfo, ErrLoadInfo) and the Warning codes (ErrWarn,
// ErrWarnDataTruncated). Real errors all sit at or above ErrStart.
//
// The distinction matters wherever a failure has consequences a warning must
// not have -- aborting a transaction, for one: truncating a value is reported
// through this type but is not a reason to discard a user's work.
func (e *Error) IsRealError() bool {
	return e.code >= ErrStart
}

// Special handling of OK code.   This code are not errors, but used to
// signal different success conditions.  One user is StopCurrRecur.
// TAE use it to loop over memory data structures.  They are tight,
// performance critical loops, so we cannot afford to new an Error and
// definitely not construct call stack and do logging.  Note that exactly
// because of these, Ok code does not have any contextual info.  It is
// just a code.
//
// For these, we have a local var, and caller can use GetOkXXX() to get
// *Error.  The returned *Error can be tested with either
//
//	   if err == GetOkXXX()
//	or if moerr.IsMoErrCode(err, moerr.OkXXX)
//
// They are both fast, one with less typing and the other is consistent
// with other error code checking.
var errOkStopCurrRecur = Error{code: OkStopCurrRecur, message: "StopCurrRecur", sqlState: "00000"}
var errOkExpectedEOF = Error{code: OkExpectedEOF, message: "ExpectedEOF", sqlState: "00000"}
var errOkExpectedEOB = Error{code: OkExpectedEOB, message: "ExpectedEOB", sqlState: "00000"}
var errOkExpectedDup = Error{code: OkExpectedDup, message: "ExpectedDup", sqlState: "00000"}
var errOkExpectedPossibleDup = Error{code: OkExpectedPossibleDup, message: "OkExpectedPossibleDup", sqlState: "00000"}
var errOkExpectedNotSafeToStartTransfer = Error{code: OkExpectedNotSafeToStartTransfer, message: "OkExpectedNotSafeToStartTransfer", sqlState: "00000"}
var errOkExpectedMigrationPolicyChanged = Error{code: OkExpectedMigrationPolicyChanged, message: "OkExpectedMigrationPolicyChanged", sqlState: "00000"}
var errOkExpectedMigrationPreparedState = Error{code: OkExpectedMigrationPreparedState, message: "OkExpectedMigrationPreparedState", sqlState: "00000"}
var errOkExpectedMigrationRoleChanged = Error{code: OkExpectedMigrationRoleChanged, message: "OkExpectedMigrationRoleChanged", sqlState: "00000"}
var errOkExpectedMigrationTableNameModeChanged = Error{code: OkExpectedMigrationTableNameModeChanged, message: "OkExpectedMigrationTableNameModeChanged", sqlState: "00000"}
var errMysqlClientQuit = Error{code: MysqlClientQuit, message: "MysqlClientQuit", sqlState: "00000"}

/*
GetOk is useless in general, should just use nil.

var errOk = Error{Ok, 0, "Succeeded", "00000"}
func GetOk() *Error {
	return &errOk
}
*/

func GetOkStopCurrRecur() *Error {
	return &errOkStopCurrRecur
}

func GetOkExpectedEOF() *Error {
	return &errOkExpectedEOF
}

func GetOkExpectedEOB() *Error {
	return &errOkExpectedEOB
}

func GetOkExpectedDup() *Error {
	return &errOkExpectedDup
}

func GetOkExpectedPossibleDup() *Error {
	return &errOkExpectedPossibleDup
}

func GetOkExpectedNotSafeToStartTransfer() *Error {
	return &errOkExpectedNotSafeToStartTransfer
}

func GetOkExpectedMigrationPolicyChanged() *Error {
	return &errOkExpectedMigrationPolicyChanged
}

func GetOkExpectedMigrationPreparedState() *Error {
	return &errOkExpectedMigrationPreparedState
}

func GetOkExpectedMigrationRoleChanged() *Error {
	return &errOkExpectedMigrationRoleChanged
}

func GetOkExpectedMigrationTableNameModeChanged() *Error {
	return &errOkExpectedMigrationTableNameModeChanged
}

func GetMysqlClientQuit() *Error {
	return &errMysqlClientQuit
}

func NewInfo(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrInfo, msg)
}

func NewLoadInfo(ctx context.Context, rec, del, skip, warn, writeTimeOut uint64) *Error {
	return newError(ctx, ErrLoadInfo, rec, del, skip, warn, writeTimeOut)
}

func NewWarn(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrWarn, msg)
}

func NewBadS3Config(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrBadS3Config, msg)
}

func NewInternalErrorf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrInternal, msg)
}

func NewInternalError(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrInternal, msg)
}

func NewUpgrateError(ctx context.Context, dbName string, table string, tenant string, tenantId uint32, errmsg string) *Error {
	return newError(ctx, ErrUpgrateError, dbName, table, tenant, tenantId, errmsg)
}

func NewNYIf(ctx context.Context, format string, args ...any) *Error {
	return NewNYI(ctx, fmt.Sprintf(format, args...))
}

func NewNYI(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrNYI, msg)
}

func NewNotSupportedf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrNotSupported, msg)
}

func NewNotSupported(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrNotSupported, msg)
}

func NewRemoteDispatchNotRegistered(ctx context.Context, uuid string) *Error {
	return newError(ctx, ErrRemoteDispatchNotRegistered, uuid)
}

func NewOOM(ctx context.Context) *Error {
	return newError(ctx, ErrOOM)
}

// NewMPoolCapacity reports a physical allocator or MPool capacity failure.
// Its dedicated wire code lets pressure recovery distinguish retryable
// physical capacity from unrelated OOMs without wrapping the MO error.
func NewMPoolCapacity(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrMPoolCapacity, msg)
}

// NewResourceExhaustedf preserves the existing resource-exhaustion wire code
// while adding bounded, actionable context for guards that reject before the
// allocator or operating system itself fails. The formatted message is
// serialized with the error, so remote execution does not collapse the
// diagnostic back to a generic internal error.
func NewResourceExhaustedf(ctx context.Context, format string, args ...any) *Error {
	err := newError(ctx, ErrOOM)
	err.message = fmt.Sprintf("error: resource exhausted: %s", fmt.Sprintf(format, args...))
	return err
}

func NewQueryInterrupted(ctx context.Context) *Error {
	return newError(ctx, ErrQueryInterrupted)
}

func NewQueryTimeout(ctx context.Context) *Error {
	return newError(ctx, ErrQueryTimeout)
}

func NewDivByZero(ctx context.Context) *Error {
	return newError(ctx, ErrDivByZero)
}

func NewRegexpPositionError(ctx context.Context, name string, pos int64) *Error {
	e := NewInvalidInput(ctx, "Index out of bounds in regular expression search.")
	e.mysqlCode = ER_REGEXP_INDEX_OUTOFBOUNDS_ERROR
	e.sqlState = "HY000"
	e.message = "Index out of bounds in regular expression search."
	if name != "regexp_instr" && pos < 1 {
		e.mysqlCode = ER_WRONG_PARAMETERS_TO_NATIVE_FCT
		e.sqlState = "42000"
		e.message = fmt.Sprintf("Incorrect parameters in the call to native function '%s'", name)
	}
	return e
}

func NewRegexpReturnOptionError(ctx context.Context) *Error {
	return NewWrongArguments(ctx, "regexp_instr: return_option must be 1 or 0.")
}

func NewInvalidJSONPathAt(ctx context.Context, offset int) *Error {
	e := NewInvalidJSONPath(ctx)
	e.message += fmt.Sprintf(" The error is around character position %d.", offset)
	return e
}

func NewInvalidJSONTextAt(ctx context.Context, argument int, function, reason string, offset int64) *Error {
	e := NewInvalidJSONTextInParam(ctx, argument, function)
	e.message = fmt.Sprintf("Invalid JSON text in argument %d to function %s: %q at position %d.", argument, function, reason, offset)
	return e
}

func NewRegexpIllegalArgument(ctx context.Context) *Error {
	return newError(ctx, ErrRegexpIllegalArgument)
}

func NewOutOfRangef(ctx context.Context, typ string, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrOutOfRange, typ, msg)
}

func NewOutOfRange(ctx context.Context, typ string, msg string) *Error {
	return newError(ctx, ErrOutOfRange, typ, msg)
}

func NewDataTruncatedf(ctx context.Context, typ string, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDataTruncated, typ, msg)
}

// NewAssignmentValueTruncated returns a statement error with MySQL diagnostic
// 1265/01000 using the same error code as ENUM and SET assignment truncation.
func NewAssignmentValueTruncated(ctx context.Context, message string) *Error {
	return newError(ctx, ErrEnumSetValueTruncated, message)
}

func NewGroupConcatCut(ctx context.Context, row uint64) *Error {
	return newError(ctx, ErrGroupConcatCut, row)
}

func NewEnumSetValueTruncated(ctx context.Context, message string) *Error {
	return newError(ctx, ErrEnumSetValueTruncated, message)
}

func NewUnknownCharacterSet(ctx context.Context, charset string) *Error {
	return newError(ctx, ErrUnknownCharacterSet, charset)
}

func NewUnknownCollation(ctx context.Context, collation string) *Error {
	return newError(ctx, ErrUnknownCollation, collation)
}

func NewCollationCharsetMismatch(ctx context.Context, collation, charset string) *Error {
	return newError(ctx, ErrCollationCharsetMismatch, collation, charset)
}

func NewWrongValueForVar(ctx context.Context, name, value string) *Error {
	return newError(ctx, ErrWrongValueForVar, name, value)
}

func NewInvalidArg(ctx context.Context, arg string, val any) *Error {
	msg := fmt.Sprintf("%v", val)
	return newError(ctx, ErrInvalidArg, arg, msg)
}

func NewTruncatedWrongValue(ctx context.Context, typ, value string) *Error {
	return newError(ctx, ErrTruncatedWrongValue, typ, value)
}

func NewTruncatedValueForField(ctx context.Context, t, v, c string, idx int) *Error {
	return newError(ctx, ErrTruncatedWrongValueForField, t, v, c, idx)
}

func NewBadConfigf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrBadConfig, msg)
}

func NewBadConfig(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrBadConfig, msg)
}

// NewJSONTableError reports a JSON_TABLE error with the MySQL error code and
// SQLSTATE MySQL uses for it, such as 3156 (invalid value for the column
// type), 3665 (missing value), 3666 (array or object in a scalar column),
// 3669 (value out of range) or 3667 (missing alias).
func NewJSONTableError(ctx context.Context, mysqlCode uint16, msg string) *Error {
	err := newError(ctx, ErrJSONTable, msg)
	if item, ok := MysqlErrorMsgRefer[mysqlCode]; ok && len(item.SqlStates) > 0 {
		err.mysqlCode = mysqlCode
		err.sqlState = item.SqlStates[0]
	}
	return err
}

// NewDropGeneratedDependency keeps the internal invalid-input classification
// while returning the MySQL diagnostic for DROP COLUMN.
func NewDropGeneratedDependency(ctx context.Context, column, dependent string) *Error {
	err := NewInvalidInputf(ctx, "Cannot modify column '%s': generated column '%s' depends on it", column, dependent)
	err.mysqlCode = ER_DEPENDENT_BY_GENERATED_COLUMN
	return err
}

func NewInvalidInputf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrInvalidInput, msg)
}

func NewInvalidInput(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrInvalidInput, msg)
}

func NewDuplicatedValueInType(ctx context.Context, column, value, typeName string) *Error {
	return newError(ctx, ErrDupValueInType, column, value, typeName)
}

// FormatDuplicatedValueInType formats a diagnostic without reporting an error.
func FormatDuplicatedValueInType(column, value, typeName string) string {
	return fmt.Sprintf(errorMsgRefer[ErrDupValueInType].errorMsgOrFormat, column, value, typeName)
}

func NewWrongArguments(ctx context.Context, function string) *Error {
	return newError(ctx, ErrWrongArguments, function)
}

func NewWrongUsage(ctx context.Context, first, second string) *Error {
	return newError(ctx, ErrWrongUsage, first, second)
}

func NewUpdateTableUsed(ctx context.Context, table string) *Error {
	return newError(ctx, ErrUpdateTableUsed, table)
}

func NewWindowInvalidUse(ctx context.Context, function string) *Error {
	return newError(ctx, ErrWindowInvalidUse, function)
}

func NewInvalidJSONCharset(ctx context.Context, charset string) *Error {
	return newError(ctx, ErrInvalidJSONCharset, charset)
}

// NewInvalidTypeForJSONParam reports MySQL 3146 for functions that
// distinguish binary strings from non-string arguments.
func NewInvalidTypeForJSONParam(ctx context.Context, argument int, function string) *Error {
	return newError(ctx, ErrInvalidTypeForJSONParam, argument, function)
}

func NewInvalidJSONTextInParam(ctx context.Context, argument int, function string) *Error {
	return newError(ctx, ErrInvalidJSONTextInParam, argument, function)
}

func NewInvalidJSONPath(ctx context.Context) *Error {
	return newError(ctx, ErrInvalidJSONPath)
}

func NewInvalidJSONPathArrayCell(ctx context.Context) *Error {
	return newError(ctx, ErrInvalidJSONPathArrayCell)
}

func NewInvalidJSONPathWildcard(ctx context.Context) *Error {
	return newError(ctx, ErrInvalidJSONPathWildcard)
}

func NewJSONDocumentNullKey(ctx context.Context) *Error {
	return newError(ctx, ErrJSONDocumentNullKey)
}

func NewJSONDocumentNullKeyNoCtx() *Error {
	return NewJSONDocumentNullKey(Context())
}

func NewJSONVacuousPath(ctx context.Context) *Error {
	return newError(ctx, ErrJSONVacuousPath)
}

func NewJSONBadOneOrAllArg(ctx context.Context, function string) *Error {
	return newError(ctx, ErrJSONBadOneOrAllArg, function)
}

func NewInvalidTypeForJSON(ctx context.Context, argument int, function string) *Error {
	return newError(ctx, ErrInvalidTypeForJSON, argument, function)
}

func NewIllegalMixOfCollations(ctx context.Context, left, leftRank, right, rightRank, operation string) *Error {
	return newError(ctx, ErrIllegalMixOfCollations, left, leftRank, right, rightRank, operation)
}

func NewCannotConvertString(ctx context.Context, value, from, to string) *Error {
	return newError(ctx, ErrCannotConvertString, value, from, to)
}

func NewUnknownStmtHandler(ctx context.Context, name, operation string) *Error {
	return newError(ctx, ErrUnknownStmtHandler, name, operation)
}

func NewSyntaxErrorf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrSyntaxError, msg)
}

func NewSyntaxError(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrSyntaxError, msg)
}

func NewParseErrorf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrParseError, msg)
}
func NewParseError(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrParseError, msg)
}

// NewRawParseError constructs a direct *Error with ErrParseError (20303 -> 1064/42000)
// and synchronous error reporting without prepending "SQL parser error: " to msg.
func NewRawParseError(ctx context.Context, msg string) *Error {
	item := errorMsgRefer[ErrParseError]
	err := &Error{
		code:      ErrParseError,
		mysqlCode: item.mysqlCode,
		message:   msg,
		sqlState:  item.sqlStates[0],
	}
	_ = errutil.WithContextWithDepth(ctx, err, 1)
	return err
}

func NewConstraintViolationf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrConstraintViolation, msg)
}

func NewLocalInfileDisabled(ctx context.Context) *Error {
	return newError(ctx, ErrLocalInfileDisabled)
}

func NewUnsupportedPS(ctx context.Context) *Error {
	return newError(ctx, ErrUnsupportedPS)
}

func NewNoDefaultForField(ctx context.Context, column string) error {
	return WithMySQLDiagnostic(NewInvalidInputf(ctx, "Field '%s' doesn't have a default value", column), ER_NO_DEFAULT_FOR_FIELD, "HY000")
}

func NewBadNullError(ctx context.Context, column string) *Error {
	return newError(ctx, ErrBadNullError, column)
}

func NewGeneratedColumnValue(ctx context.Context, column, table string) *Error {
	return newError(ctx, ErrGeneratedColumnValue, column, table)
}

func NewUngroupedColumn(ctx context.Context, column string, hasGroupBy bool) *Error {
	if hasGroupBy {
		return newError(ctx, ErrUngroupedColumn, column)
	}
	return newError(ctx, ErrAggregateWithoutGroup, column)
}

func NewConstraintViolation(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrConstraintViolation, msg)
}

func NewUnsupportedDML(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	noReportCtx := errutil.ContextWithNoReport(ctx, true)
	return newError(noReportCtx, ErrUnsupportedDML, msg)
}

func NewEmptyVector(ctx context.Context) *Error {
	return newError(ctx, ErrEmptyVector)
}

func NewFileNotFound(ctx context.Context, f string) *Error {
	return newError(ctx, ErrFileNotFound, f)
}

func NewFileNotFoundErrorf(ctx context.Context, format string, args ...any) *Error {
	return newError(ctx, ErrFileNotFound, fmt.Sprintf(format, args...))
}

func NewResultFileNotFound(ctx context.Context, f string) *Error {
	return newError(ctx, ErrResultFileNotFound, f)
}

func NewNoConfig(ctx context.Context, f string) *Error {
	return newError(ctx, ErrNoConfig, f)
}

func NewFileAlreadyExists(ctx context.Context, f string) *Error {
	return newError(ctx, ErrFileAlreadyExists, f)
}

func NewDBAlreadyExists(ctx context.Context, db string) *Error {
	return newError(ctx, ErrDBAlreadyExists, db)
}

func NewTableAlreadyExists(ctx context.Context, t string) *Error {
	return newError(ctx, ErrTableAlreadyExists, t)
}

func NewUnexpectedEOF(ctx context.Context, f string) *Error {
	return newError(ctx, ErrUnexpectedEOF, f)
}

func NewEmptyRange(ctx context.Context, f string) *Error {
	return newError(ctx, ErrEmptyRange, f)
}

func NewSizeNotMatch(ctx context.Context, f string) *Error {
	return newError(ctx, ErrSizeNotMatch, f)
}

func NewNoProgress(ctx context.Context, f string) *Error {
	return newError(ctx, ErrNoProgress, f)
}

func NewInvalidPath(ctx context.Context, f string) *Error {
	return newError(ctx, ErrInvalidPath, f)
}

func NewInvalidStatef(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrInvalidState, msg)
}

func NewInvalidState(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrInvalidState, msg)
}

func NewInvalidTask(ctx context.Context, runner string, id uint64) *Error {
	return newError(ctx, ErrInvalidTask, runner, id)
}

func NewInvalidServiceIndex(ctx context.Context, idx int) *Error {
	return newError(ctx, ErrInvalidServiceIndex, idx)
}

func NewLogServiceNotReady(ctx context.Context) *Error {
	return newError(ctx, ErrLogServiceNotReady)
}

func NewBadDB(ctx context.Context, name string) *Error {
	noReportCtx := errutil.ContextWithNoReport(ctx, true)
	return newError(noReportCtx, ErrBadDB, name)
}

func NewNoDB(ctx context.Context) *Error {
	noReportCtx := errutil.ContextWithNoReport(ctx, true)
	return newError(noReportCtx, ErrNoDB)
}

func NewNoWorkingStore(ctx context.Context) *Error {
	return newError(ctx, ErrNoWorkingStore)
}

func NewNoService(ctx context.Context, name string) *Error {
	return newError(ctx, ErrNoService, name)
}

func NewDupServiceName(ctx context.Context, name string) *Error {
	return newError(ctx, ErrDupServiceName, name)
}

func NewWrongService(ctx context.Context, exp, got string) *Error {
	return newError(ctx, ErrWrongService, exp, got)
}

func NewNoHAKeeper(ctx context.Context) *Error {
	return newError(ctx, ErrNoHAKeeper)
}

func NewInvalidTruncateLsn(ctx context.Context, shardId, idx uint64) *Error {
	return newError(ctx, ErrInvalidTruncateLsn, shardId, idx)
}

func NewNotLeaseHolder(ctx context.Context, holderId uint64) *Error {
	return newError(ctx, ErrNotLeaseHolder, holderId)
}

// NewShowCreateNotFound preserves the invalid-input classification while
// returning the specific MySQL diagnostic for an absent routine or account.
func NewShowCreateNotFound(ctx context.Context, code uint16, object string) *Error {
	var kind string
	switch code {
	case ER_SP_DOES_NOT_EXIST:
		kind = "PROCEDURE"
	case ER_CANNOT_USER:
		kind = "SHOW CREATE USER"
	default:
		return NewInvalidArg(ctx, "SHOW CREATE error code", code)
	}
	return newShowCreateDiagnostic(ctx, code, kind, object)
}

// NewShowCreateUserDenied reports denial before testing for account existence.
func NewShowCreateUserDenied(ctx context.Context, user, host string) *Error {
	return newShowCreateDiagnostic(ctx, ER_DBACCESS_DENIED_ERROR, user, host, "mysql")
}

func newShowCreateDiagnostic(ctx context.Context, code uint16, args ...any) *Error {
	item := MysqlErrorMsgRefer[code]
	msg := fmt.Sprintf(item.ErrorMsgOrFormat, args...)
	err := NewInvalidInput(ctx, msg)
	err.mysqlCode, err.sqlState, err.message = code, item.SqlStates[0], msg
	return err
}

func NewNoSuchTable(ctx context.Context, db, tbl string) *Error {
	noReportCtx := errutil.ContextWithNoReport(ctx, true)
	return newError(noReportCtx, ErrNoSuchTable, db, tbl)
}

// NewNoSuchTablef keeps the caller's diagnostic while exposing MySQL error 1146.
func NewNoSuchTablef(ctx context.Context, format string, args ...any) *Error {
	err := NewNoSuchTable(ctx, "", "")
	err.message = fmt.Sprintf(format, args...)
	return err
}

func NewErrDropNonExistsTable(ctx context.Context, db, tbl string) *Error {
	noReportCtx := errutil.ContextWithNoReport(ctx, true)
	return newError(noReportCtx, ErrDropNonExistsTable, db+"."+tbl)
}

func NewNoSuchSequence(ctx context.Context, db, tbl string) *Error {
	noReportCtx := errutil.ContextWithNoReport(ctx, true)
	return newError(noReportCtx, ErrNoSuchSequence, db, tbl)
}

func NewBadView(ctx context.Context, db, v string) *Error {
	return newError(ctx, ErrBadView, db, v)
}

func NewRPCTimeout(ctx context.Context) *Error {
	return newError(ctx, ErrRPCTimeout)
}

func NewClientClosed(ctx context.Context) *Error {
	return newError(ctx, ErrClientClosed)
}

func NewBackendClosed(ctx context.Context) *Error {
	return newError(ctx, ErrBackendClosed)
}

func NewStreamClosed(ctx context.Context) *Error {
	return newError(ctx, ErrStreamClosed)
}

func NewNoAvailableBackend(ctx context.Context) *Error {
	return newError(ctx, ErrNoAvailableBackend)
}

func NewBackendCannotConnect(ctx context.Context) *Error {
	return newError(ctx, ErrBackendCannotConnect)
}

func NewServiceUnavailable(ctx context.Context, reason string) *Error {
	return newError(ctx, ErrServiceUnavailable, reason)
}

func NewConnectionReset(ctx context.Context) *Error {
	return newError(ctx, ErrConnectionReset)
}

func NewAllCNServersBusyNoCtx() *Error {
	return newError(Context(), ErrAllCNServersBusy)
}

// IsConnectionRelatedRPCError returns true if the error is related to network/connection
// issues. This includes backend closed, connection failures, and service unavailability.
// Note: Whether to retry on these errors depends on the caller's specific requirements.
// Some callers (e.g., CDC) may retry on ErrClientClosed, while others may not.
func IsConnectionRelatedRPCError(err error) bool {
	if err == nil {
		return false
	}
	return IsMoErrCode(err, ErrBackendClosed) ||
		IsMoErrCode(err, ErrNoAvailableBackend) ||
		IsMoErrCode(err, ErrBackendCannotConnect) ||
		IsMoErrCode(err, ErrServiceUnavailable) ||
		IsMoErrCode(err, ErrConnectionReset)
}

// IsRPCClientClosed returns true if the error indicates the RPC client
// has been closed. Whether to retry depends on the caller's shutdown logic.
func IsRPCClientClosed(err error) bool {
	if err == nil {
		return false
	}
	return IsMoErrCode(err, ErrClientClosed)
}

// IsSyncProtectionValidationError checks if error is any sync protection validation error.
// This allows CN to easily distinguish sync protection validation errors from other commit errors.
func IsSyncProtectionValidationError(err error) bool {
	if err == nil {
		return false
	}
	return IsMoErrCode(err, ErrSyncProtectionNotFound) ||
		IsMoErrCode(err, ErrSyncProtectionSoftDelete) ||
		IsMoErrCode(err, ErrSyncProtectionExpired)
}

func NewTxnClosed(ctx context.Context, txnID []byte) *Error {
	id := "unknown"
	if len(txnID) > 0 {
		id = hex.EncodeToString(txnID)
	}
	return newError(ctx, ErrTxnClosed, id)
}

func NewTxnWriteConflictf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrTxnWriteConflict, msg)
}

func NewTxnWriteConflict(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrTxnWriteConflict, msg)
}

func NewMissingTxn(ctx context.Context) *Error {
	return newError(ctx, ErrMissingTxn)
}

func NewUnresolvedConflict(ctx context.Context) *Error {
	return newError(ctx, ErrUnresolvedConflict)
}

func NewTxnErrorf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrTxnError, msg)
}

func NewTxnError(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrTxnError, msg)
}

func NewTAEErrorf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrTAEError, msg)
}

func NewTAEError(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrTAEError, msg)
}

func NewTNShardNotFound(ctx context.Context, uuid string, id uint64) *Error {
	return newError(ctx, ErrTNShardNotFound, uuid, id)
}

func NewShardNotReported(ctx context.Context, uuid string, id uint64) *Error {
	return newError(ctx, ErrShardNotReported, uuid, id)
}

func NewDragonboatTimeoutf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatTimeout, msg)
}

func NewDragonboatTimeout(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrDragonboatTimeout, msg)
}

func NewDragonboatTimeoutTooSmallf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatTimeoutTooSmall, msg)
}

func NewDragonboatTimeoutTooSmall(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrDragonboatTimeoutTooSmall, msg)
}

func NewDragonboatInvalidDeadlinef(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatInvalidDeadline, msg)
}

func NewDragonboatInvalidDeadline(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrDragonboatInvalidDeadline, msg)
}

func NewDragonboatRejectedf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatRejected, msg)
}

func NewDragonboatRejected(ctx context.Context, msg string, args ...any) *Error {
	return newError(ctx, ErrDragonboatRejected, msg)
}

func NewDragonboatInvalidPayloadSizef(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatInvalidPayloadSize, msg)
}

func NewDragonboatInvalidPayloadSize(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrDragonboatInvalidPayloadSize, msg)
}

func NewDragonboatShardNotReadyf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatShardNotReady, msg)
}

func NewDragonboatShardNotReady(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrDragonboatShardNotReady, msg)
}

func NewDragonboatSystemClosedf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatSystemClosed, msg)
}
func NewDragonboatSystemClosed(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrDragonboatSystemClosed, msg)
}

func NewDragonboatInvalidRangef(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatInvalidRange, msg)
}
func NewDragonboatInvalidRange(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrDragonboatInvalidRange, msg)
}

func NewDragonboatShardNotFoundf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatShardNotFound, msg)
}

func NewDragonboatShardNotFound(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrDragonboatShardNotFound, msg)
}

func NewDragonboatOtherSystemErrorf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrDragonboatOtherSystemError, msg)
}

func NewDragonboatOtherSystemError(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrDragonboatOtherSystemError, msg)
}

func NewErrDropNonExistsDB(ctx context.Context, name string) *Error {
	return newError(ctx, ErrDropNonExistsDB, name)
}

func NewTAERead(ctx context.Context) *Error {
	return newError(ctx, ErrTAERead)
}

func NewRpcError(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrRpcError, msg)
}

func NewWaitTxn(ctx context.Context) *Error {
	return newError(ctx, ErrWaitTxn)
}

func NewTxnNotFound(ctx context.Context) *Error {
	return newError(ctx, ErrTxnNotFound)
}

func NewTxnNotActive(ctx context.Context, st string) *Error {
	return newError(ctx, ErrTxnNotActive, st)
}

func NewTAEWrite(ctx context.Context) *Error {
	return newError(ctx, ErrTAEWrite)
}

func NewTAECommitf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrTAECommit, msg)
}

func NewTAECommit(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrTAECommit, msg)
}

func NewTAERollbackf(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrTAERollback, msg)
}

func NewTAERollback(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrTAERollback, msg)
}

func NewTAEPreparef(ctx context.Context, format string, args ...any) *Error {
	msg := fmt.Sprintf(format, args...)
	return newError(ctx, ErrTAEPrepare, msg)
}

func NewTAEPrepare(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrTAEPrepare, msg)
}

func NewTAEPossibleDuplicate(ctx context.Context) *Error {
	return newError(ctx, ErrTAEPossibleDuplicate)
}

func NewTxnRWConflict(ctx context.Context) *Error {
	return newError(ctx, ErrTxnRWConflict)
}

func NewTxnWWConflict(
	ctx context.Context,
	tableID uint64,
	s string) *Error {
	e := newError(ctx, ErrTxnWWConflict)
	e.detail = fmt.Sprintf("tableID: %d, %s", tableID, s)
	return e
}

func NewNotFound(ctx context.Context) *Error {
	return newError(ctx, ErrNotFound)
}

func NewDuplicate(ctx context.Context) *Error {
	return newError(ctx, ErrDuplicate)
}

func NewDuplicateEntry(ctx context.Context, entry string, key string) *Error {
	return newError(ctx, ErrDuplicateEntry, entry, key)
}

func NewWrongValueCountOnRow(ctx context.Context, row int) *Error {
	return newError(ctx, ErrWrongValueCountOnRow, row)
}

func NewViewWrongList(ctx context.Context) *Error {
	return newError(ctx, ErrViewWrongList)
}

func NewViewSelectTmpTable(ctx context.Context, table string) *Error {
	return newError(ctx, ErrViewSelectTmpTable, table)
}

func NewOperandColumns(ctx context.Context, columns int) *Error {
	return newError(ctx, ErrOperandColumns, columns)
}

func NewErrSubqueryNo1Row(ctx context.Context) *Error {
	return newError(ctx, ErrSubqueryNo1Row)
}

func NewDerivedMustHaveAlias(ctx context.Context) *Error {
	return newError(ctx, ErrDerivedMustHaveAlias)
}

func NewBadFieldError(ctx context.Context, column, table string) *Error {
	return newError(ctx, ErrBadFieldError, column, table)
}

// NewBadFieldErrorf keeps the planner diagnostic while reporting MySQL 1054.
func NewBadFieldErrorf(ctx context.Context, format string, args ...any) *Error {
	err := NewBadFieldError(ctx, "", "")
	err.message = fmt.Sprintf(format, args...)
	return err
}

func NewWrongDatetimeSpec(ctx context.Context, val string) *Error {
	return newError(ctx, ErrWrongDatetimeSpec, val)
}

func NewRoleGrantedToSelf(ctx context.Context, from, to string) *Error {
	return newError(ctx, ErrRoleGrantedToSelf, from, to)
}

func NewTxnInternal(ctx context.Context) *Error {
	return newError(ctx, ErrTxnInternal)
}

func NewTxnReadConflict(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrTxnReadConflict, msg)
}

func NewPrimaryKeyDuplicated(ctx context.Context, k any) *Error {
	return newError(ctx, ErrPrimaryKeyDuplicated, k)
}

func NewDuplicateKey(ctx context.Context, k string) *Error {
	return newError(ctx, ErrDuplicateKey, k)
}

func NewAppendableObjectNotFound(ctx context.Context) *Error {
	return newError(ctx, ErrAppendableObjectNotFound)
}

func NewAppendableBlockNotFound(ctx context.Context) *Error {
	return newError(ctx, ErrAppendableBlockNotFound)
}

func NewTxnNeedRetry(ctx context.Context) *Error {
	return newError(ctx, ErrTxnNeedRetry)
}

func NewTxnNeedRetryWithDefChanged(ctx context.Context) *Error {
	return newError(ctx, ErrTxnNeedRetryWithDefChanged)
}

func NewTxnCannotRetry(ctx context.Context) *Error {
	return newError(ctx, ErrTxnCannotRetry)
}

func NewDeadLockDetected(ctx context.Context) *Error {
	return newError(ctx, ErrDeadLockDetected)
}

func NewDeadlockCheckBusy(ctx context.Context) *Error {
	return newError(ctx, ErrDeadlockCheckBusy)
}

func NewCannotCommitOrphan(ctx context.Context) *Error {
	return newError(ctx, ErrCannotCommitOrphan)
}

func NewCannotCommitOnInvalidCN(ctx context.Context) *Error {
	return newError(ctx, ErrCannotCommitOnInvalidCN)
}

func NewLockTableBindChanged(ctx context.Context) *Error {
	return newError(ctx, ErrLockTableBindChanged)
}

func NewLockTableNotFound(ctx context.Context) *Error {
	return newError(ctx, ErrLockTableNotFound)
}

func NewLockConflict(ctx context.Context) *Error {
	return newError(ctx, ErrLockConflict)
}

func NewRemoteLockAdmissionExpired(ctx context.Context) *Error {
	return newError(ctx, ErrRemoteLockAdmissionExpired)
}

func NewRemoteLockWaitTimeout(ctx context.Context) *Error {
	return newError(ctx, ErrRemoteLockWaitTimeout)
}

func NewForwardBindBusy(ctx context.Context) *Error {
	return newError(ctx, ErrForwardBindBusy)
}

func NewLockWaitTimeout(ctx context.Context) *Error {
	return newError(ctx, ErrLockWaitTimeout)
}

func NewLockNowait(ctx context.Context) *Error {
	return newError(ctx, ErrLockNowait)
}

func NewPartitionFunctionIsNotAllowed(ctx context.Context) *Error {
	return newError(ctx, ErrPartitionFunctionIsNotAllowed)
}

func NewWrongExprInPartitionFunc(ctx context.Context) *Error {
	return newError(ctx, ErrWrongExprInPartitionFunc)
}

func NewMultipleDefConstInListPart(ctx context.Context) *Error {
	return newError(ctx, ErrMultipleDefConstInListPart)
}

func NewPartitionConstDomain(ctx context.Context) *Error {
	return newError(ctx, ErrPartitionConstDomain)
}

func NewFieldNotFoundPart(ctx context.Context) *Error {
	return newError(ctx, ErrFieldNotFoundPart)
}
func NewPartitionsMustBeDefined(ctx context.Context, k any) *Error {
	return newError(ctx, ErrPartitionsMustBeDefined, k)
}

func NewWrongTypeColumnValue(ctx context.Context) *Error {
	return newError(ctx, ErrWrongTypeColumnValue)
}

func NewValuesIsNotIntType(ctx context.Context, k any) *Error {
	return newError(ctx, ErrValuesIsNotIntType, k)
}

func NewErrPartitionColumnList(ctx context.Context) *Error {
	return newError(ctx, ErrPartitionColumnList)
}

func NewSameNamePartition(ctx context.Context, k any) *Error {
	return newError(ctx, ErrSameNamePartition, k)
}

func NewSameNamePartitionField(ctx context.Context, k any) *Error {
	return newError(ctx, ErrSameNamePartitionField, k)
}

func NewErrMaxvalueInValuesIn(ctx context.Context) *Error {
	return newError(ctx, ErrMaxvalueInValuesIn)
}

func NewErrRowSinglePartitionField(ctx context.Context) *Error {
	return newError(ctx, ErrRowSinglePartitionField)
}

func NewErrTooManyPartitionFuncFields(ctx context.Context, k any) *Error {
	return newError(ctx, ErrTooManyPartitionFuncFields, k)
}

func NewErrOnlyOnRangeListPartition(ctx context.Context, operation string) *Error {
	return newError(ctx, ErrOnlyOnRangeListPartition, operation)
}

func NewErrAddPartitionNoNewPartition(ctx context.Context) *Error {
	return newError(ctx, ErrAddPartitionNoNewPartition)
}

func NewErrCoalesceOnlyOnHashPartition(ctx context.Context) *Error {
	return newError(ctx, ErrCoalesceOnlyOnHashPartition)
}

func NewErrCoalescePartitionNoPartition(ctx context.Context) *Error {
	return newError(ctx, ErrCoalescePartitionNoPartition)
}

func NewErrUnknownPartition(ctx context.Context, name, table string) *Error {
	return newError(ctx, ErrUnknownPartition, name, table)
}

func NewErrPartitionRequiresValues(ctx context.Context, method, kind string) *Error {
	return newError(ctx, ErrPartitionRequiresValues, method, kind)
}

func NewErrPartitionWrongValues(ctx context.Context, method, kind string) *Error {
	return newError(ctx, ErrPartitionWrongValues, method, kind)
}

func NewErrDropLastPartition(ctx context.Context) *Error {
	return newError(ctx, ErrDropLastPartition)
}

func NewErrTooManyPartitions(ctx context.Context) *Error {
	return newError(ctx, ErrTooManyPartitions)
}

func NewPartitionFuncNotAllowed(ctx context.Context, k any) *Error {
	return newError(ctx, ErrPartitionFuncNotAllowed, k)
}

func NewFieldTypeNotAllowedAsPartitionField(ctx context.Context, k any) *Error {
	return newError(ctx, ErrFieldTypeNotAllowedAsPartitionField, k)
}

func NewPartitionNoTemporary(ctx context.Context) *Error {
	return newError(ctx, ErrPartitionNoTemporary)
}

func NewBlobFieldInPartFunc(ctx context.Context) *Error {
	return newError(ctx, ErrBlobFieldInPartFunc)
}

func NewUniqueKeyNeedAllFieldsInPf(ctx context.Context, k any) *Error {
	return newError(ctx, ErrUniqueKeyNeedAllFieldsInPf, k)
}

func NewErrPartitionMaxvalue(ctx context.Context) *Error {
	return newError(ctx, ErrPartitionMaxvalue)
}

func NewErrRangeNotIncreasing(ctx context.Context) *Error {
	return newError(ctx, ErrRangeNotIncreasing)
}

func NewErrForeignKeyOnPartitioned(ctx context.Context) *Error {
	return newError(ctx, ErrForeignKeyOnPartitioned)
}
func NewCheckRecursiveLevel(ctx context.Context) *Error {
	return newError(ctx, ErrCheckRecursiveLevel)
}

func NewCteMemoryQuotaExceeded(ctx context.Context, projected, limit uint64) *Error {
	return newError(ctx, ErrCteMemoryQuotaExceeded, projected, limit)
}

func NewErrTooManyFields(ctx context.Context) *Error {
	return newError(ctx, ErrTooManyFields)
}

func NewErrDupFieldName(ctx context.Context, k any) *Error {
	return newError(ctx, ErrDupFieldName, k)
}

func NewErrKeyColumnDoesNotExist(ctx context.Context, k any) *Error {
	return newError(ctx, ErrKeyColumnDoesNotExist, k)
}

func NewErrKeyDoesNotExist(ctx context.Context, key any, table any) *Error {
	return newError(ctx, ErrKeyDoesNotExist, key, table)
}

func NewErrCantDropFieldOrKey(ctx context.Context, k any) *Error {
	return newError(ctx, ErrCantDropFieldOrKey, k)
}

func NewErrMultiplePriKey(ctx context.Context) *Error {
	return newError(ctx, ErrMultiplePriKey)
}

func NewErrTooManyKeys(ctx context.Context, k any) *Error {
	return newError(ctx, ErrTooManyKeys, k)
}

func NewErrTooManyKeyParts(ctx context.Context, k any) *Error {
	return newError(ctx, ErrTooManyKeyParts, k)
}

func NewErrWrongColumnName(ctx context.Context, k any) *Error {
	return newError(ctx, ErrWrongColumnName, k)
}

// NewTooLongIdentifier keeps the invalid index name classification and
// reports the more specific MySQL identifier-length diagnostic.
func NewTooLongIdentifier(ctx context.Context, name string) *Error {
	err := NewErrWrongNameForIndex(ctx, name)
	item := MysqlErrorMsgRefer[ER_TOO_LONG_IDENT]
	err.mysqlCode = ER_TOO_LONG_IDENT
	err.sqlState = item.SqlStates[0]
	err.message = fmt.Sprintf(item.ErrorMsgOrFormat, name)
	return err
}

func NewErrWrongNameForIndex(ctx context.Context, k any) *Error {
	return newError(ctx, ErrWrongNameForIndex, k)
}

func NewErrInvalidDefault(ctx context.Context, k any) *Error {
	return newError(ctx, ErrInvalidDefault, k)
}

func NewSelectIntoRows(ctx context.Context) *Error    { return newError(ctx, ErrSelectIntoRows) }
func NewSecureFilePriv(ctx context.Context) *Error    { return newError(ctx, ErrSecureFilePriv) }
func NewSelectIntoColumns(ctx context.Context) *Error { return newError(ctx, ErrSelectIntoColumns) }

func NewErrCastWidthExceeded(ctx context.Context, msg string) *Error {
	return newError(ctx, ErrCastWidthExceeded, msg)
}

func NewErrDropIndexNeededInForeignKey(ctx context.Context, args1 any) *Error {
	return newError(ctx, ErrDropIndexNeededInForeignKey, args1)
}

func NewErrFKIncompatibleColumns(ctx context.Context, oriColName any, refColName any, fkName any) *Error {
	return newError(ctx, ErrFKIncompatibleColumns, oriColName, refColName, fkName)
}

func NewErrForeignKeyColumnCannotChangeChild(ctx context.Context, args1 any, args2 any, args3 any) *Error {
	return newError(ctx, ErrForeignKeyColumnCannotChangeChild, args1, args2, args3)
}

func NewErrForeignKeyColumnCannotChange(ctx context.Context, oriColName any, fkName any) *Error {
	return newError(ctx, ErrForeignKeyColumnCannotChange, oriColName, fkName)
}

func NewErrTableMustHaveColumns(ctx context.Context) *Error {
	return newError(ctx, ErrTableMustHaveColumns)
}

func NewErrCantRemoveAllFields(ctx context.Context) *Error {
	return newError(ctx, ErrCantRemoveAllFields)
}

func NewErrTruncateIllegalFK(ctx context.Context, table string) *Error {
	return newError(ctx, ErrTruncateIllegalFK, table)
}

func NewErrFkColumnCannotDropChild(ctx context.Context, oriColName any, childFKName any, childTableName any) *Error {
	return newError(ctx, ErrFkColumnCannotDropChild, oriColName, childFKName, childTableName)
}

func NewErrFkColumnCannotDrop(ctx context.Context, colName any, fKName any) *Error {
	return newError(ctx, ErrFkColumnCannotDrop, colName, fKName)
}

func NewErrDependentByPartitionFunction(ctx context.Context, colName any) *Error {
	return newError(ctx, ErrDependentByPartitionFunction, colName)
}

func NewErrAlterOperationNotSupportedReasonFkRename(ctx context.Context) *Error {
	return newError(ctx, ErrAlterOperationNotSupportedReasonFkRename)
}

func NewErrPrimaryCantHaveNull(ctx context.Context) *Error {
	return newError(ctx, ErrPrimaryCantHaveNull)
}

func NewErrPartitionMgmtOnNonpartitioned(ctx context.Context) *Error {
	return newError(ctx, ErrPartitionMgmtOnNonpartitioned)
}

func NewErrUnsupportedOption(ctx context.Context, option string) *Error {
	return newError(ctx, ErrUnsupportedOption, option)
}

func NewErrInvalidValue(ctx context.Context, option string, value string) *Error {
	return newError(ctx, ErrInvalidValue, option, value)
}

func NewErrLackOption(ctx context.Context, option string) *Error {
	return newError(ctx, ErrLackOption, option)
}

func NewErrDuplicateConnector(ctx context.Context, tableName string) *Error {
	return newError(ctx, ErrDuplicateConnector, tableName)
}

func NewErrUnsupportedDataType(ctx context.Context, typ any) *Error {
	return newError(ctx, ErrUnsupportedDataType, typ)
}

func NewErrTaskNotFound(ctx context.Context, taskID uint64) *Error {
	return newError(ctx, ErrTaskNotFound, taskID)
}

func NewErrTooManyParameter(ctx context.Context) *Error {
	return newError(ctx, ErrTooManyParameter)
}

func NewErrTooManyWindows(ctx context.Context, count, maximum int) *Error {
	return newError(ctx, ErrTooManyWindows, count, maximum)
}

func NewWindowNoSuchWindow(ctx context.Context, name string) *Error {
	return newError(ctx, ErrWindowNoSuchWindow, name)
}

func NewWindowCircularityInWindowGraph(ctx context.Context) *Error {
	return newError(ctx, ErrWindowCircularityInWindowGraph)
}

func NewWindowNoChildPartitioning(ctx context.Context) *Error {
	return newError(ctx, ErrWindowNoChildPartitioning)
}

func NewWindowNoInheritFrame(ctx context.Context, name string) *Error {
	return newError(ctx, ErrWindowNoInheritFrame, name)
}

func NewWindowNoRedefineOrderBy(ctx context.Context, childName, baseName string) *Error {
	return newError(ctx, ErrWindowNoRedefineOrderBy, childName, baseName)
}

func NewWindowDuplicateName(ctx context.Context, name string) *Error {
	return newError(ctx, ErrWindowDuplicateName, name)
}

func NewErrFKRowIsReferenced(ctx context.Context) *Error {
	return newError(ctx, ErrFKRowIsReferenced)
}

func NewErrDuplicateKeyName(ctx context.Context, fkName any) *Error {
	return newError(ctx, ErrDuplicateKeyName, fkName)
}

func NewErrFKNoReferencedRow2(ctx context.Context) *Error {
	return newError(ctx, ErrFKNoReferencedRow2)
}

func NewErrBlobCantHaveDefault(ctx context.Context, arg any) *Error {
	return newError(ctx, ErrBlobCantHaveDefault, arg)
}

func NewCantCompileForPrepare(ctx context.Context) *Error {
	return newError(ctx, ErrCantCompileForPrepare)
}

func NewTableMustHaveVisibleColumn(ctx context.Context) *Error {
	return newError(ctx, ErrTableMustHaveAVisibleColumn)
}

func NewCheckConstraintNotFound(ctx context.Context, name string) *Error {
	return newError(ctx, ErrCheckConstraintNotFound, name)
}

func NewMaxPreparedStmtCountReached(ctx context.Context, limit uint64) *Error {
	return newError(ctx, ErrMaxPreparedStmtCountReached, limit)
}

func NewTxnUnknown(ctx context.Context, txnID string) *Error {
	return newError(ctx, ErrTxnUnknown, txnID)
}

func NewErrExecutorRunning(ctx context.Context, executor string) *Error {
	return newError(ctx, ErrExecutorRunning, executor)
}

func NewErrTooBigPrecision(ctx context.Context, precision int64, funcName string, maxPrecision uint64) *Error {
	return newError(ctx, ErrTooBigPrecision, precision, funcName, maxPrecision)
}

func NewCCPRReadOnly(ctx context.Context) *Error {
	return newError(ctx, ErrCCPRReadOnly)
}

var contextFunc atomic.Value

// noReportCtx is a cached context that suppresses error reporting.
// Used by NoCtx functions for high-frequency errors that should not log.
var noReportCtx context.Context

func SetContextFunc(f func() context.Context) {
	contextFunc.Store(f)
}

// Context should be trace.DefaultContext
func Context() context.Context {
	return contextFunc.Load().(func() context.Context)()
}

// NoReportContext returns a context that suppresses error logging.
// Use this for errors that are expected in retry loops or high-frequency paths.
// When this context is passed to NewXXX functions, no log will be emitted,
// but the error will still contain proper stack information.
func NoReportContext() context.Context {
	return noReportCtx
}

func init() {
	SetContextFunc(func() context.Context { return context.Background() })
	// Initialize the no-report context for high-frequency errors
	noReportCtx = errutil.ContextWithNoReport(context.Background(), true)
}

func NewCantExecuteInReadOnlyTransaction(ctx context.Context) *Error {
	return newError(ctx, ErrCantExecuteInReadOnlyTransaction)
}

func NewCantChangeTxCharacteristics(ctx context.Context) *Error {
	return newError(ctx, ErrCantChangeTxn)
}

// WithMySQLDiagnostic retains the engine code and message for internal
// consumers while using the context-specific MySQL wire diagnostic.
func WithMySQLDiagnostic(err error, code uint16, state string) error {
	e, ok := err.(*Error)
	if !ok {
		return err
	}
	copyErr := *e
	copyErr.mysqlCode = code
	copyErr.sqlState = state
	return &copyErr
}
