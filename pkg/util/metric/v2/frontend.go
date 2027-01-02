// Copyright 2023 Matrix Origin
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

package v2

import "github.com/prometheus/client_golang/prometheus"

const frontendMetrics subsystem = "frontend"

var (
	acceptConnDurationHistogram = frontendMetrics.histogramVec(
		"accept_connection_duration", "Bucketed histogram of accept connection duration.",
		getDurationBuckets(), "label",
	)
	CreatedDurationHistogram          = acceptConnDurationHistogram.WithLabelValues("created")
	EstablishDurationHistogram        = acceptConnDurationHistogram.WithLabelValues("establish")
	UpgradeTLSDurationHistogram       = acceptConnDurationHistogram.WithLabelValues("upgradeTLS")
	AuthenticateDurationHistogram     = acceptConnDurationHistogram.WithLabelValues("authenticate")
	SendErrPacketDurationHistogram    = acceptConnDurationHistogram.WithLabelValues("send-err-packet")
	SendOKPacketDurationHistogram     = acceptConnDurationHistogram.WithLabelValues("send-ok-packet")
	CheckTenantDurationHistogram      = acceptConnDurationHistogram.WithLabelValues("check-tenant")
	CheckUserDurationHistogram        = acceptConnDurationHistogram.WithLabelValues("check-user")
	CheckRoleDurationHistogram        = acceptConnDurationHistogram.WithLabelValues("check-role")
	CheckDbNameDurationHistogram      = acceptConnDurationHistogram.WithLabelValues("check-dbname")
	InitGlobalSysVarDurationHistogram = acceptConnDurationHistogram.WithLabelValues("init-global-sys-var")

	routineCounter        = frontendMetrics.counterVec("routine_count", "routine counter.", "label")
	CreatedRoutineCounter = routineCounter.WithLabelValues("created")
	CloseRoutineCounter   = routineCounter.WithLabelValues("close")

	requestCounter            = frontendMetrics.counterVec("request_count", "request counter.", "label")
	StartHandleRequestCounter = requestCounter.WithLabelValues("start-handle")
	EndHandleRequestCounter   = requestCounter.WithLabelValues("end-handle")

	resolveDurationHistogram = frontendMetrics.histogramVec(
		"resolve_duration", "Bucketed histogram of txnCompilerContext.Resolve duration.",
		getDurationBuckets(), "label",
	)

	TotalResolveDurationHistogram   = resolveDurationHistogram.WithLabelValues("total-resolve")
	EnsureDatabaseDurationHistogram = resolveDurationHistogram.WithLabelValues("ensure-database")
	GetSubMetaDurationHistogram     = resolveDurationHistogram.WithLabelValues("get-sub-meta")
	CheckSubValidDurationHistogram  = resolveDurationHistogram.WithLabelValues("check-sub-valid")
	GetRelationDurationHistogram    = resolveDurationHistogram.WithLabelValues("get-relation")
	OpenDBDurationHistogram         = resolveDurationHistogram.WithLabelValues("open-db")
	OpenTableDurationHistogram      = resolveDurationHistogram.WithLabelValues("open-table")
	GetTmpTableDurationHistogram    = resolveDurationHistogram.WithLabelValues("get-tmp-table")

	createAccountDurationHistogram = frontendMetrics.histogramVec(
		"create_account_duration", "Bucketed histogram of Create Account duration.",
		getDurationBuckets(), "label",
	)

	TotalCreateDurationHistogram              = createAccountDurationHistogram.WithLabelValues("total-create")
	Step1DurationHistogram                    = createAccountDurationHistogram.WithLabelValues("step1")
	Step2DurationHistogram                    = createAccountDurationHistogram.WithLabelValues("step2")
	CreateTablesInMoCatalogDurationHistogram  = createAccountDurationHistogram.WithLabelValues("create-tables-in-mo-catalog")
	ExecDDL1DurationHistogram                 = createAccountDurationHistogram.WithLabelValues("exec-ddl1")
	InitData1DurationHistogram                = createAccountDurationHistogram.WithLabelValues("init-data1")
	CreateTablesInSystemDurationHistogram     = createAccountDurationHistogram.WithLabelValues("create-tables-in-system")
	CreateTablesInInfoSchemaDurationHistogram = createAccountDurationHistogram.WithLabelValues("create-tables-in-info-schema")

	pubSubDurationHistogram = frontendMetrics.histogramVec(
		"pub_sub_duration", "Bucketed histogram of pub sub duration.",
		getDurationBuckets(), "label",
	)
	CreatePubHistogram = pubSubDurationHistogram.WithLabelValues("create-pub")
	AlterPubHistogram  = pubSubDurationHistogram.WithLabelValues("alter-pub")
	DropPubHistogram   = pubSubDurationHistogram.WithLabelValues("drop-pub")
	ShowPubHistogram   = pubSubDurationHistogram.WithLabelValues("show-pub")
	ShowSubHistogram   = pubSubDurationHistogram.WithLabelValues("show-sub")

	sqlLengthHistogram = frontendMetrics.histogramVec(
		"input_sql_length", "Bucketed histogram of Input SQL Length",
		prometheus.ExponentialBuckets(64, 2, 20), "label",
	) //from 64, to 64 * 2 ^20

	TotalSQLLengthHistogram          = sqlLengthHistogram.WithLabelValues("total-sql-length")
	LoadDataInlineSQLLengthHistogram = sqlLengthHistogram.WithLabelValues("load-data-inline-sql-length")
	OtherSQLLengthHistogram          = sqlLengthHistogram.WithLabelValues("other-sql-length")

	cdcRecordCounter     = frontendMetrics.counterVec("cdc_record_count", "Count of records cdc read and sink", "type")
	CdcReadRecordCounter = cdcRecordCounter.WithLabelValues("read")
	CdcSinkRecordCounter = cdcRecordCounter.WithLabelValues("sink")

	cdcErrorCounter          = frontendMetrics.counterVec("cdc_error_count", "Count of error", "type")
	CdcMysqlConnErrorCounter = cdcErrorCounter.WithLabelValues("mysql-conn")
	CdcMysqlSinkErrorCounter = cdcErrorCounter.WithLabelValues("mysql-sink")

	cdcProcessingRecordCountGauge = frontendMetrics.gaugeVec(
		"cdc_processing_record_count", "Count of records cdc has read but not sunk",
		"type",
	)
	CdcTotalProcessingRecordCountGauge = cdcProcessingRecordCountGauge.WithLabelValues("total")

	cdcMemoryGauge           = frontendMetrics.gaugeVec("cdc_memory", "Memory used by cdc", "type")
	CdcHoldChangesBytesGauge = cdcMemoryGauge.WithLabelValues("hold-changes")
	CdcMpoolInUseBytesGauge  = cdcMemoryGauge.WithLabelValues("mpool-inuse")

	cdcDurationHistogram = frontendMetrics.histogramVec(
		"cdc_duration", "Bucketed histogram of each phase duration of cdc task.",
		getDurationBuckets(), "type",
	)
	CdcReadDurationHistogram    = cdcDurationHistogram.WithLabelValues("read")
	CdcAppendDurationHistogram  = cdcDurationHistogram.WithLabelValues("append")
	CdcSinkDurationHistogram    = cdcDurationHistogram.WithLabelValues("sink")
	CdcSendSqlDurationHistogram = cdcDurationHistogram.WithLabelValues("send-sql")
)
