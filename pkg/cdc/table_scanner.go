// Copyright 2021 Matrix Origin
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

package cdc

import (
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/objectio"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

const (
	DefaultSlowThreshold          = 10 * time.Minute
	DefaultPrintInterval          = 5 * time.Minute
	DefaultWatermarkCleanupPeriod = 5 * time.Minute
	DefaultCleanupWarnThreshold   = 5 * time.Second
)

type TableDetectorOptions struct {
	SlowThreshold        time.Duration
	PrintInterval        time.Duration
	CleanupPeriod        time.Duration
	CleanupWarnThreshold time.Duration
}

func normalizeTableDetectorOptions(opts *TableDetectorOptions) {
	if opts.SlowThreshold <= 0 {
		opts.SlowThreshold = DefaultSlowThreshold
	}
	if opts.PrintInterval <= 0 {
		opts.PrintInterval = DefaultPrintInterval
	}
	if opts.CleanupPeriod <= 0 {
		opts.CleanupPeriod = DefaultWatermarkCleanupPeriod
	}
	if opts.CleanupWarnThreshold <= 0 {
		opts.CleanupWarnThreshold = DefaultCleanupWarnThreshold
	}
}

var defaultTableDetectorOptions = TableDetectorOptions{
	SlowThreshold:        DefaultSlowThreshold,
	PrintInterval:        DefaultPrintInterval,
	CleanupPeriod:        DefaultWatermarkCleanupPeriod,
	CleanupWarnThreshold: DefaultCleanupWarnThreshold,
}

type TableDetectorOption func(*TableDetectorOptions)

func applyTableDetectorOptions(opts ...TableDetectorOption) TableDetectorOptions {
	options := defaultTableDetectorOptions
	for _, opt := range opts {
		opt(&options)
	}
	normalizeTableDetectorOptions(&options)
	return options
}

func WithTableDetectorSlowThreshold(d time.Duration) TableDetectorOption {
	return func(o *TableDetectorOptions) {
		o.SlowThreshold = d
	}
}

func WithTableDetectorPrintInterval(d time.Duration) TableDetectorOption {
	return func(o *TableDetectorOptions) {
		o.PrintInterval = d
	}
}

func WithTableDetectorCleanupPeriod(d time.Duration) TableDetectorOption {
	return func(o *TableDetectorOptions) {
		o.CleanupPeriod = d
	}
}

func WithTableDetectorCleanupWarnThreshold(d time.Duration) TableDetectorOption {
	return func(o *TableDetectorOptions) {
		o.CleanupWarnThreshold = d
	}
}

const tableDetectorKey = "cdc-table-detector"

var cdcScanTableInjected = objectio.CDCScanTableInjected

func newTableDetector(exec executor.SQLExecutor, opts ...TableDetectorOption) *TableDetector {
	options := applyTableDetectorOptions(opts...)
	td := &TableDetector{
		Mp:                   make(map[uint32]TblMap),
		Callbacks:            make(map[string]TableCallback),
		exec:                 exec,
		CallBackAccountId:    make(map[string]uint32),
		SubscribedAccountIds: make(map[uint32][]string),
		CallBackDbName:       make(map[string][]string),
		SubscribedDbNames:    make(map[string][]string),
		CallBackTableName:    make(map[string][]string),
		SubscribedTableNames: make(map[string][]string),
		cdcStateManager:      NewCDCStateManager(),
		cleanupPeriod:        options.CleanupPeriod,
		cleanupWarn:          options.CleanupWarnThreshold,
		nowFn:                time.Now,
	}
	td.scanTableFn = td.scanTable
	return td
}

// StartTableDetector binds the detector to the CN that owns its executor.
func StartTableDetector(rt runtime.Runtime, owner *stopper.Stopper, exec executor.SQLExecutor, opts ...TableDetectorOption) error {
	d := newTableDetector(exec, opts...)
	rt.SetGlobalVariables(tableDetectorKey, d)
	err := owner.RunNamedTask("cdc-table-detector", func(ctx context.Context) {
		<-ctx.Done()
		d.Close()
		rt.CompareAndDeleteGlobalVariables(tableDetectorKey, d)
	})
	if err != nil {
		d.Close()
		rt.CompareAndDeleteGlobalVariables(tableDetectorKey, d)
	}
	return err
}

var GetTableDetector = func(cnUUID string) *TableDetector {
	if rt := runtime.ServiceRuntime(cnUUID); rt != nil {
		if d, ok := rt.GetGlobalVariables(tableDetectorKey); ok {
			return d.(*TableDetector)
		}
	}
	return nil
}

// TblMap key is dbName.tableName, e.g. db1.t1
type TblMap map[string]*DbTableInfo

type TableCallback func(map[uint32]TblMap) error

type TableIterationState struct {
	CreateAt time.Time
	EndAt    time.Time
	FromTs   types.TS
	ToTs     types.TS
}
type CDCStateManager struct {
	activeRunners map[string]*TableIterationState
	mu            sync.RWMutex
}

func NewCDCStateManager() *CDCStateManager {
	return &CDCStateManager{
		activeRunners: make(map[string]*TableIterationState),
		mu:            sync.RWMutex{},
	}
}

func (s *CDCStateManager) AddActiveRunner(tblInfo *DbTableInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := GenDbTblKey(tblInfo.SourceDbName, tblInfo.SourceTblName)
	s.activeRunners[key] = &TableIterationState{
		CreateAt: time.Now(),
		EndAt:    time.Now(),
		FromTs:   types.TS{},
		ToTs:     types.TS{},
	}
}

func (s *CDCStateManager) RemoveActiveRunner(tblInfo *DbTableInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := GenDbTblKey(tblInfo.SourceDbName, tblInfo.SourceTblName)
	delete(s.activeRunners, key)
}

func (s *CDCStateManager) UpdateActiveRunner(tblInfo *DbTableInfo, fromTs, toTs types.TS, start bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := GenDbTblKey(tblInfo.SourceDbName, tblInfo.SourceTblName)
	runner := s.activeRunners[key]
	if runner != nil {
		if start {
			runner.CreateAt = time.Now()
			runner.FromTs = fromTs
			runner.ToTs = toTs
			runner.EndAt = time.Time{}
		} else {
			runner.EndAt = time.Now()
		}
	}
}

func (s *CDCStateManager) PrintActiveRunners(slowThreshold time.Duration) {
	if s == nil {
		return
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now()
	totalRunners := len(s.activeRunners)
	activeRunners := 0
	slowRunners := 0
	completedRunners := 0
	slowRunnersDetails := ""

	for info, state := range s.activeRunners {
		// Count active vs completed runners
		if state.EndAt.Equal(time.Time{}) {
			activeRunners++

			// Check if slow
			if state.CreateAt.Before(now.Add(-slowThreshold)) {
				slowRunners++
				duration := time.Since(state.CreateAt)
				slowRunnersDetails += fmt.Sprintf(
					"\n  %s: from=%s to=%s duration=%v",
					info,
					state.FromTs.ToString(),
					state.ToTs.ToString(),
					duration,
				)
			}
		} else {
			completedRunners++
		}
	}

	// Always log summary
	logutil.Info(
		"cdc.table_detector.state_summary",
		zap.Int("total-runners", totalRunners),
		zap.Int("active-runners", activeRunners),
		zap.Int("completed-runners", completedRunners),
		zap.Int("slow-runners", slowRunners),
		zap.Duration("slow-threshold", slowThreshold),
	)

	// Log slow runners details if any
	if slowRunners > 0 {
		logutil.Warn(
			"cdc.table_detector.slow_runners",
			zap.Int("count", slowRunners),
			zap.String("details", slowRunnersDetails),
		)
	}
}

type TableDetector struct {
	Mp        map[uint32]TblMap
	Callbacks map[string]TableCallback
	exec      executor.SQLExecutor
	cancel    context.CancelFunc

	CallBackAccountId    map[string]uint32
	SubscribedAccountIds map[uint32][]string

	// taskname -> [db1, db2 ...]
	CallBackDbName map[string][]string
	// dbname -> [taska, taskb ...]
	SubscribedDbNames map[string][]string

	// taskname -> [tbl1, tbl2 ...]
	CallBackTableName map[string][]string
	// tablename -> [taska, taskb ...]
	SubscribedTableNames map[string][]string

	scanTableFn func(context.Context) error

	// to make sure there is at most only one handleNewTables running, so the truncate info will not be lost
	handling        bool
	lastMp          map[uint32]TblMap
	mu              sync.Mutex
	cdcStateManager *CDCStateManager
	cleanupPeriod   time.Duration
	cleanupWarn     time.Duration
	nowFn           func() time.Time

	closed      bool
	loopDone    chan struct{}
	callbacksWG sync.WaitGroup
}

// RegisterIfAbsent registers the task only if it has not been registered before.
// Returns false if the CN has stopped accepting work or the task already exists.
func (s *TableDetector) RegisterIfAbsent(id string, accountId uint32, dbs []string, tables []string, cb TableCallback) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.Callbacks[id]; exists || s.closed {
		return false
	}
	if len(s.Callbacks) == 0 && s.cancel == nil {
		s.startScanLoop()
	}

	s.registerLocked(id, accountId, dbs, tables, cb)
	return true
}

func (s *TableDetector) registerLocked(id string, accountId uint32, dbs []string, tables []string, cb TableCallback) {
	s.SubscribedAccountIds[accountId] = append(s.SubscribedAccountIds[accountId], id)
	s.CallBackAccountId[id] = accountId

	for _, db := range dbs {
		s.SubscribedDbNames[db] = append(s.SubscribedDbNames[db], id)
	}
	s.CallBackDbName[id] = dbs

	for _, table := range tables {
		s.SubscribedTableNames[table] = append(s.SubscribedTableNames[table], id)
	}
	s.CallBackTableName[id] = tables

	s.Callbacks[id] = cb
	logutil.Debug(
		"cdc.table_detector.register",
		zap.String("task-id", id),
		zap.Uint32("account-id", accountId),
	)
}

// IsTaskRegistered checks if a task is already registered
func (s *TableDetector) IsTaskRegistered(id string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	_, exists := s.Callbacks[id]
	return exists
}

func (s *TableDetector) UnRegister(id string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if accountID, ok := s.CallBackAccountId[id]; ok {
		if tasks, ok := s.SubscribedAccountIds[accountID]; ok {
			s.SubscribedAccountIds[accountID] = slices.DeleteFunc(tasks, func(taskID string) bool {
				return taskID == id
			})
			if len(s.SubscribedAccountIds[accountID]) == 0 {
				delete(s.SubscribedAccountIds, accountID)
			}
		}
		delete(s.CallBackAccountId, id)
	}

	if dbs, ok := s.CallBackDbName[id]; ok {
		for _, db := range dbs {
			if tasks, ok := s.SubscribedDbNames[db]; ok {
				s.SubscribedDbNames[db] = slices.DeleteFunc(tasks, func(taskID string) bool {
					return taskID == id
				})
				if len(s.SubscribedDbNames[db]) == 0 {
					delete(s.SubscribedDbNames, db)
				}
			}
		}
		delete(s.CallBackDbName, id)
	}

	if tables, ok := s.CallBackTableName[id]; ok {
		for _, table := range tables {
			if tasks, ok := s.SubscribedTableNames[table]; ok {
				s.SubscribedTableNames[table] = slices.DeleteFunc(tasks, func(taskID string) bool {
					return taskID == id
				})
				if len(s.SubscribedTableNames[table]) == 0 {
					delete(s.SubscribedTableNames, table)
				}
			}
		}
		delete(s.CallBackTableName, id)
	}

	delete(s.Callbacks, id)

	logutil.Debug(
		"cdc.table_detector.unregister",
		zap.String("task-id", id),
	)
}

// Called under mu, so Close cannot miss a newly admitted loop.
func (s *TableDetector) startScanLoop() {
	ctx, cancel := context.WithCancel(defines.AttachAccountId(context.Background(), catalog.System_Account))
	s.cancel = cancel
	s.loopDone = make(chan struct{})
	go func() {
		defer close(s.loopDone)
		s.scanTableLoop(ctx)
	}()
}

func (s *TableDetector) scanTableLoop(ctx context.Context) {
	defer s.callbacksWG.Wait()
	logutil.Debug("cdc.table_detector.scan_start")
	defer logutil.Debug("cdc.table_detector.scan_end")

	var tickerDuration, retryTickerDuration time.Duration
	if msg, injected := cdcScanTableInjected(); injected || msg == "fast scan" {
		tickerDuration = 1 * time.Millisecond
		retryTickerDuration = 1 * time.Millisecond
	} else {
		tickerDuration = 15 * time.Second
		retryTickerDuration = 5 * time.Second
	}
	ticker := time.NewTicker(tickerDuration)
	defer ticker.Stop()

	retryTicker := time.NewTicker(retryTickerDuration)
	defer retryTicker.Stop()

	printInterval := DefaultPrintInterval
	if printInterval <= 0 {
		logutil.Warn(
			"cdc.table_detector.print_interval_invalid",
			zap.Duration("interval", printInterval),
			zap.Duration("fallback", DefaultPrintInterval),
		)
		printInterval = DefaultPrintInterval
	}
	printStateTicker := time.NewTicker(printInterval)
	defer printStateTicker.Stop()

	cleanupPeriod := s.cleanupPeriod
	if cleanupPeriod <= 0 {
		logutil.Warn(
			"cdc.table_detector.cleanup_period_invalid",
			zap.Duration("period", cleanupPeriod),
			zap.Duration("fallback", DefaultWatermarkCleanupPeriod),
		)
		cleanupPeriod = DefaultWatermarkCleanupPeriod
	}
	cleanupTicker := time.NewTicker(cleanupPeriod)
	defer cleanupTicker.Stop()

	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()

			if s.handling {
				s.mu.Unlock()
				continue
			}

			s.mu.Unlock()

			s.scanAndProcess(ctx)
		case <-retryTicker.C:
			s.mu.Lock()
			handling, lastMp := s.handling, s.lastMp
			s.mu.Unlock()
			if handling || lastMp == nil {
				continue
			}

			s.callbacksWG.Go(func() { s.processCallback(ctx, lastMp) })
		case <-printStateTicker.C:
			s.cdcStateManager.PrintActiveRunners(DefaultSlowThreshold)
		case <-cleanupTicker.C:
			s.cleanupOrphanWatermarks(ctx)
		}
	}
}

func (s *TableDetector) scanAndProcess(ctx context.Context) {
	// Defensive: ensure scanTableFn is set (for testing scenarios)
	if s.scanTableFn == nil {
		logutil.Warn("cdc.table_detector.scan_skipped", zap.String("reason", "scanTableFn is nil"))
		return
	}

	if err := s.scanTableFn(ctx); err != nil {
		logutil.Error("cdc.table_detector.scan_error", zap.Error(err))
		return
	}

	s.mu.Lock()
	s.lastMp = s.Mp
	mp := s.lastMp
	s.mu.Unlock()

	s.callbacksWG.Go(func() { s.processCallback(ctx, mp) })
}

func (s *TableDetector) processCallback(ctx context.Context, tables map[uint32]TblMap) {
	s.mu.Lock()
	if s.handling || ctx.Err() != nil {
		s.mu.Unlock()
		return
	}
	s.handling = true
	callbacks := make([]TableCallback, 0, len(s.Callbacks))
	for _, cb := range s.Callbacks {
		callbacks = append(callbacks, cb)
	}
	s.mu.Unlock()

	var err error
	var panicVal any
	defer func() {
		if r := recover(); r != nil {
			panicVal = r
			err = moerr.NewInternalErrorNoCtx(fmt.Sprintf("callback panic: %v", r))
			logutil.Error(
				"cdc.table_detector.callback_panic",
				zap.Any("panic", r),
				zap.ByteString("stack", debug.Stack()),
			)
		}

		s.mu.Lock()
		if err != nil {
			logutil.Warn("cdc.table_detector.callback_failed", zap.Error(err))
		} else {
			logutil.Debug("cdc.table_detector.callback_success")
			s.lastMp = nil
		}
		s.handling = false
		s.mu.Unlock()

		if panicVal != nil {
			panic(panicVal)
		}
	}()

	for _, cb := range callbacks {
		if ctx.Err() != nil {
			return
		}
		if cbErr := cb(tables); cbErr != nil {
			err = cbErr
		}
	}
}

func (s *TableDetector) cleanupOrphanWatermarks(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if s.exec == nil {
		logutil.Debug("cdc.table_detector.cleanup_watermark_skip", zap.String("reason", "executor nil"))
		return
	}

	sql := CDCSQLBuilder.DeleteOrphanWatermarkSQL()
	cleanupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	logutil.Debug(
		"cdc.table_detector.cleanup_watermark_execute",
		zap.String("sql", sql),
	)
	start := s.now()
	res, err := s.exec.Exec(
		cleanupCtx,
		sql,
		executor.Options{}.
			WithStatementOption(
				executor.StatementOption{}.
					WithAccountID(catalog.System_Account).
					WithDisableLog(),
			),
	)
	if err != nil {
		logutil.Error(
			"cdc.table_detector.cleanup_watermark_failed",
			zap.Error(err),
			zap.Duration("duration", s.now().Sub(start)),
		)
		return
	}

	if res.AffectedRows > 0 {
		duration := s.now().Sub(start)
		fields := []zap.Field{
			zap.Uint64("deleted-rows", res.AffectedRows),
			zap.Duration("duration", duration),
			zap.String("sql", commonutil.Abbreviate(sql, 500)),
		}
		if duration > s.cleanupWarn {
			logutil.Warn(
				"cdc.table_detector.cleanup_watermark_slow",
				fields...,
			)
		} else {
			logutil.Debug(
				"cdc.table_detector.cleanup_watermark_done",
				fields...,
			)
		}
	}
}

func (s *TableDetector) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *TableDetector) Close() {
	s.mu.Lock()
	s.closed = true
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
	done := s.loopDone
	s.mu.Unlock()
	if done != nil {
		<-done
	}
}

func (s *TableDetector) scanTable(parent context.Context) error {
	ctx, cancel := context.WithTimeoutCause(parent, 10*time.Second, moerr.CauseTableDetectorScan)
	defer cancel()
	var (
		accountIds string
		dbNames    string
		tableNames string
		mp         = make(map[uint32]TblMap)
	)

	s.mu.Lock()

	if len(s.SubscribedAccountIds) == 0 || len(s.SubscribedDbNames) == 0 || len(s.SubscribedTableNames) == 0 {
		s.Mp = mp
		s.mu.Unlock()
		return nil
	}
	var i int
	for accountId := range s.SubscribedAccountIds {
		if i != 0 {
			accountIds += ","
		}
		accountIds += fmt.Sprintf("%d", accountId)
		i++
	}
	dbNamesSlice := make([]string, 0, len(s.SubscribedDbNames))
	for dbName := range s.SubscribedDbNames {
		if dbName == "*" {
			dbNames = "*"
			break
		}
		dbNamesSlice = append(dbNamesSlice, dbName)
	}
	if dbNames != "*" {
		dbNames = AddSingleQuotesJoin(dbNamesSlice)
	}
	tableNamesSlice := make([]string, 0, len(s.SubscribedTableNames))
	for tableName := range s.SubscribedTableNames {
		if tableName == "*" {
			tableNames = "*"
			break
		}
		tableNamesSlice = append(tableNamesSlice, tableName)
	}
	if tableNames != "*" {
		tableNames = AddSingleQuotesJoin(tableNamesSlice)
	}
	s.mu.Unlock()

	result, err := s.exec.Exec(
		ctx,
		CDCSQLBuilder.CollectTableInfoSQL(accountIds, dbNames, tableNames),
		executor.Options{}.WithStatementOption(executor.StatementOption{}.WithDisableLog()),
	)
	if err != nil {
		return err
	}
	defer result.Close()

	var scanErr error
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			tblId := vector.MustFixedColWithTypeCheck[uint64](cols[0])[i]
			tblName := cols[1].GetStringAt(i)
			dbId := vector.MustFixedColWithTypeCheck[uint64](cols[2])[i]
			dbName := cols[3].GetStringAt(i)
			createSql := cols[4].GetStringAt(i)
			accountId := vector.MustFixedColWithTypeCheck[uint32](cols[5])[i]
			hasForeignKey, decodeErr := tableHasForeignKeyConstraint(cols[6].GetBytesAt(i))
			if decodeErr != nil {
				scanErr = decodeErr
				logutil.Warn(
					"cdc.table_detector.scan_constraint_failed",
					zap.Uint32("account-id", accountId),
					zap.String("db", dbName),
					zap.String("table", tblName),
					zap.Error(decodeErr),
				)
				return false
			}

			// skip table with foreign key
			if hasForeignKey {
				continue
			}

			if _, ok := mp[accountId]; !ok {
				mp[accountId] = make(TblMap)
			}

			key := GenDbTblKey(dbName, tblName)

			oldInfo, exists := s.Mp[accountId][key]
			newInfo := &DbTableInfo{
				runnerState:     s.cdcStateManager,
				SourceDbId:      dbId,
				SourceDbName:    dbName,
				SourceTblId:     tblId,
				SourceTblName:   tblName,
				SourceCreateSql: createSql,
			}
			if !exists {
				mp[accountId][key] = newInfo
			} else {
				idChanged := oldInfo.OnlyDiffinTblId(newInfo)
				updatedInfo := oldInfo.Clone()
				updatedInfo.SourceDbId = dbId
				updatedInfo.SourceDbName = dbName
				updatedInfo.SourceTblId = tblId
				updatedInfo.SourceTblName = tblName
				updatedInfo.SourceCreateSql = createSql
				updatedInfo.IdChanged = updatedInfo.IdChanged || idChanged
				mp[accountId][key] = updatedInfo
			}
		}
		return true
	})
	if scanErr != nil {
		return scanErr
	}

	// replace the old table map
	s.mu.Lock()
	s.Mp = mp
	s.mu.Unlock()
	return nil
}

func tableHasForeignKeyConstraint(data []byte) (hasForeignKey bool, err error) {
	if len(data) == 0 {
		return false, nil
	}

	defer func() {
		if r := recover(); r != nil {
			err = moerr.NewInternalErrorNoCtxf("unmarshal table constraint failed: %v", r)
		}
	}()

	constraintDef := &engine.ConstraintDef{}
	if err := constraintDef.UnmarshalBinary(data); err != nil {
		return false, err
	}
	for _, constraint := range constraintDef.Cts {
		if foreignKeyDef, ok := constraint.(*engine.ForeignKeyDef); ok && len(foreignKeyDef.Fkeys) > 0 {
			return true, nil
		}
	}
	return false, nil
}
