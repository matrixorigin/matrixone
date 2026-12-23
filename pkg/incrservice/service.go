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

package incrservice

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

var (
	lazyDeleteInterval = time.Second * 10
)

type privateResetKey struct {
	txnID   string
	tableID uint64
}

type privateResetRegistration struct {
	ready chan struct{}
}

type privateResetCallback struct {
	key          privateResetKey
	registration *privateResetRegistration
}

type txnEpochCacheCallback struct {
	tableID      uint64
	cache        incrTableCache
	registration *privateResetRegistration
}

// A committed cache build owns admission until publication or invalidation.
type committedCacheBuild struct {
	ready      chan struct{}
	epoch      uint32
	allocating bool
}

type service struct {
	sid       string
	logger    *log.MOLogger
	cfg       Config
	store     IncrValueStore
	allocator valueAllocator
	stopper   *stopper.Stopper
	builders  sync.WaitGroup
	inserts   sync.WaitGroup

	mu struct {
		sync.Mutex
		closed           bool
		destroyed        map[uint64]deleteCtx
		tables           map[uint64]incrTableCache
		generation       map[uint64]uint64
		generationBuilds map[uint64]uint64
		committedBuilds  map[uint64]*committedCacheBuild
		private          map[privateResetKey]incrTableCache
		privateCallbacks map[privateResetKey]*privateResetRegistration
		createdResets    map[privateResetKey]incrTableCache
		creates          map[string][]uint64
		deletes          map[string][]deleteCtx
	}
}

func NewIncrService(
	sid string,
	store IncrValueStore,
	cfg Config,
) AutoIncrementService {
	logger := getLogger(sid)
	cfg.adjust()
	s := &service{
		sid:       sid,
		logger:    logger,
		cfg:       cfg,
		store:     store,
		allocator: newValueAllocator(sid, store),
		stopper:   stopper.NewStopper("incr-service", stopper.WithLogger(getLogger(sid).RawLogger())),
	}
	s.mu.destroyed = make(map[uint64]deleteCtx)
	s.mu.tables = make(map[uint64]incrTableCache, 1024)
	s.mu.generation = make(map[uint64]uint64, 1024)
	s.mu.generationBuilds = make(map[uint64]uint64)
	s.mu.committedBuilds = make(map[uint64]*committedCacheBuild)
	s.mu.private = make(map[privateResetKey]incrTableCache)
	s.mu.privateCallbacks = make(map[privateResetKey]*privateResetRegistration)
	s.mu.createdResets = make(map[privateResetKey]incrTableCache)
	s.mu.creates = make(map[string][]uint64, 1024)
	s.mu.deletes = make(map[string][]deleteCtx, 1024)
	if err := s.stopper.RunTask(s.destroyTables); err != nil {
		panic(err)
	}
	return s
}

func (s *service) UUID() string {
	return s.sid
}

func (s *service) Create(
	ctx context.Context,
	tableID uint64,
	cols []AutoColumn,
	txnOp client.TxnOperator,
) error {
	s.logger.Info(
		"incrservice.create.table",
		zap.Uint64("table-id", tableID),
		zap.String("txn", txnOp.Txn().DebugString()),
	)

	txnOp.AppendEventCallback(
		client.ClosedEvent,
		client.NewTxnEventCallback(s.txnClosed))
	if err := s.store.Create(ctx, tableID, cols, txnOp); err != nil {
		s.logger.Error(
			"incrservice.create.cache.failed",
			zap.Uint64("table-id", tableID),
			zap.String("txn", hex.EncodeToString(txnOp.Txn().ID)),
			zap.Error(err),
		)
		return err
	}
	c, err := newTableCache(
		ctx,
		s.sid,
		tableID,
		0,
		cols,
		s.cfg,
		s.allocator,
		txnOp,
		false,
	)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	key := string(txnOp.Txn().ID)
	s.mu.creates[key] = append(s.mu.creates[key], tableID)
	return s.doCreateLocked(
		tableID,
		c,
		txnOp.Txn().ID)
}

func (s *service) Reset(
	ctx context.Context,
	oldTableID,
	newTableID uint64,
	keep bool,
	txnOp client.TxnOperator) error {
	s.logger.Info(
		"incrservice.reset.table",
		zap.Uint64("table-id", oldTableID),
		zap.String("txn", txnOp.Txn().DebugString()),
		zap.Uint64("new-table-id", newTableID),
	)

	// The old catalog rows may already be deleted by TRUNCATE. Read allocator
	// state from the old ID but column ownership from its replacement in the
	// same txn.
	policyCtx := context.WithValue(ctx, autoColumnPolicyTableKey{}, newTableID)
	cols, err := s.store.GetColumns(policyCtx, oldTableID, txnOp)
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		s.logger.Info(
			"incrservice.reset.table.no.columns.found",
			zap.Uint64("table-id", oldTableID),
			zap.String("txn", txnOp.Txn().DebugString()),
		)
	}

	if !keep {
		for idx := range cols {
			cols[idx].Offset = 0
		}
	} else if c := s.getTableCache(oldTableID); c != nil {
		// reuse ids in cache
		if err := c.adjust(ctx, cols); err != nil {
			return err
		}
	}

	if err := s.Delete(ctx, oldTableID, txnOp); err != nil {
		return err
	}
	for idx := range cols {
		cols[idx].TableID = newTableID
	}
	return s.Create(ctx, newTableID, cols, txnOp)
}

func (s *service) Delete(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator) error {
	s.logger.Info("delete auto increment table",
		zap.Uint64("table-id", tableID),
		zap.String("txn", txnOp.Txn().DebugString()))

	txnOp.AppendEventCallback(
		client.ClosedEvent,
		client.NewTxnEventCallback(s.txnClosed))

	s.mu.Lock()
	defer s.mu.Unlock()
	delCtx, err := newDeleteCtx(ctx, tableID)
	if err != nil {
		return err
	}
	key := string(txnOp.Txn().ID)
	s.mu.deletes[key] = append(s.mu.deletes[key], delCtx)
	if s.logger.Enabled(zap.InfoLevel) {
		s.logger.Info("ready to delete auto increment table cache",
			zap.Uint64("table-id", tableID),
			zap.String("txn", hex.EncodeToString(txnOp.Txn().ID)))
	}
	return nil
}

func (s *service) GetLastAllocateTS(
	ctx context.Context,
	tableID uint64,
	autoIncrEpoch uint32,
	txnOp client.TxnOperator,
	colName string,
) (timestamp.Timestamp, error) {
	tc, err := s.acquireTableCacheForEpoch(
		ctx,
		tableID,
		autoIncrEpoch,
		txnOp)
	if err != nil {
		return timestamp.Timestamp{}, err
	}
	defer tc.release()
	ts, err := tc.getLastAllocateTS(ctx, colName)
	if err != nil {
		return timestamp.Timestamp{}, err
	}

	return ts, nil
}

func (s *service) InsertValues(
	ctx context.Context,
	tableID uint64,
	autoIncrEpoch uint32,
	txnOp client.TxnOperator,
	vecs []*vector.Vector,
	rows int,
	estimate int64,
) (GeneratedIDs, error) {
	// Admit the entire insert under the same lock that publishes a committed
	// delete. A pin spans cache reloads and private caches, and each accepted
	// allocator action independently keeps its pin until its callback ends.
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return GeneratedIDs{}, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if _, deleted := s.mu.destroyed[tableID]; deleted {
		s.mu.Unlock()
		return GeneratedIDs{}, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}
	s.inserts.Add(1)
	s.allocator.retainTable(tableID)
	s.mu.Unlock()
	defer s.inserts.Done()
	defer s.allocator.releaseTable(tableID)

	ts, err := s.acquireTableCacheForEpoch(
		ctx,
		tableID,
		autoIncrEpoch,
		txnOp)
	if err != nil {
		return GeneratedIDs{}, err
	}
	defer ts.release()
	return ts.insertAutoValues(
		ctx,
		tableID,
		vecs,
		rows,
		estimate,
	)
}

func (s *service) CurrentValue(
	ctx context.Context,
	tableID uint64,
	col string) (uint64, error) {
	ts, err := s.acquireCommittedTableCache(
		ctx,
		tableID)
	if err != nil {
		return 0, err
	}
	defer ts.release()
	// Name-based callers have not supplied a table definition. Resolve the
	// current SQL name even when the CN has a cache from before a rename.
	cols, err := s.currentColumns(ctx, tableID, ts)
	if err != nil {
		return 0, err
	}
	for _, current := range cols {
		if current.sqlName() == col {
			if current.onDemand {
				return nextDemandValue(current), nil
			}
			return ts.currentValue(ctx, tableID, current.ColName)
		}
	}
	return 0, nil
}

func (s *service) CurrentValueByIndex(
	ctx context.Context,
	tableID uint64,
	colIndex int,
) (uint64, error) {
	ts, err := s.acquireCommittedTableCache(ctx, tableID)
	if err != nil {
		return 0, err
	}
	defer ts.release()
	// The physical table and ordinal identify the allocator across a rename,
	// including when the old name has been reused by another column.
	for _, col := range ts.columns() {
		if col.ColIndex != colIndex {
			continue
		}
		if !col.onDemand {
			return ts.currentValue(ctx, tableID, col.ColName)
		}
		// Demand columns have no cached suffix. Read their live durable
		// offset by ordinal, independently of the current catalog name.
		cols, err := s.currentColumns(ctx, tableID, ts)
		if err != nil {
			return 0, err
		}
		for _, current := range cols {
			if current.ColIndex == colIndex {
				return nextDemandValue(current), nil
			}
		}
		break
	}
	return 0, nil
}

func (s *service) currentColumns(ctx context.Context, tableID uint64, ts incrTableCache) ([]AutoColumn, error) {
	var ownerTxn client.TxnOperator
	if table, ok := ts.(*tableCache); ok {
		ownerTxn = table.getTxn()
	}
	return s.store.GetColumns(ctx, tableID, ownerTxn)
}

func nextDemandValue(col AutoColumn) uint64 {
	// SHOW must not reserve values merely to display the next value.
	if col.Offset <= math.MaxUint64-col.Step {
		return col.Offset + col.Step
	}
	return 0
}

// PeekCurrentValue never turns a metadata read into range allocation.
func (s *service) PeekCurrentValue(
	ctx context.Context,
	tableID uint64,
	autoIncrEpoch uint32,
	txnOp client.TxnOperator,
	col string,
) (uint64, error) {
	var key privateResetKey
	if txnOp != nil {
		key = privateResetKey{txnID: string(txnOp.Txn().ID), tableID: tableID}
	}
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return 0, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if _, gone := s.mu.destroyed[tableID]; gone {
		s.mu.Unlock()
		return 0, nil
	}
	cache := s.mu.private[key]
	if cache == nil {
		cache = s.mu.tables[tableID]
		if cache != nil && cache.epoch() > autoIncrEpoch {
			s.mu.Unlock()
			return 0, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		if cache != nil && cache.epoch() != autoIncrEpoch {
			cache = nil
		}
	}
	if cache != nil {
		cache.acquire()
		defer cache.release()
	}
	generation := s.startGenerationBuildLocked(tableID)
	s.builders.Add(1)
	s.mu.Unlock()
	defer s.builders.Done()
	defer s.finishGenerationBuild(tableID)

	// The ALTER reset already captured its transaction's catalog columns.
	// Never call load(), which builds the private cache and allocates.
	if private, ok := cache.(*lazyPrivateTableCache); ok {
		private.mu.Lock()
		loaded := private.mu.cache
		if loaded != nil {
			loaded.acquire()
			defer loaded.release()
		}
		private.mu.Unlock()
		cache = loaded
		if cache == nil {
			return nextUnreservedAutoValue(private.cols, col), nil
		}
	}
	if c, ok := cache.(*tableCache); ok {
		for _, ac := range c.cols {
			if strings.EqualFold(ac.ColName, col) {
				cc := c.getColumnCache(ac.ColName)
				cc.Lock()
				v := cc.ranges.current()
				if v == 0 && cc.terminal {
					v = cc.terminalValue
				}
				retired := cc.retired
				cc.Unlock()
				if retired {
					return 0, moerr.NewTxnNeedRetryWithDefChanged(ctx)
				}
				if v != 0 {
					return v, nil
				}
				break
			}
		}
	}

	// Read with the same snapshot as SHOW, including transaction-local DDL.
	cols, err := s.store.GetColumns(ctx, tableID, txnOp)
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	stale := s.mu.closed || s.mu.generation[tableID] != generation
	s.mu.Unlock()
	if stale {
		return 0, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return nextUnreservedAutoValue(cols, col), nil
}

func nextUnreservedAutoValue(cols []AutoColumn, name string) uint64 {
	for _, col := range cols {
		if strings.EqualFold(col.ColName, name) {
			if col.Step != 0 && col.Offset <= math.MaxUint64-col.Step {
				return col.Offset + col.Step
			}
			return 0
		}
	}
	return 0
}

func (s *service) Reload(
	ctx context.Context,
	tableID uint64,
) error {
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	s.bumpGenerationLocked(tableID)
	c, ok := s.mu.tables[tableID]
	if !ok {
		s.mu.Unlock()
		return nil
	}

	// drop cache, will be reloaded when next query
	delete(s.mu.tables, tableID)
	s.mu.Unlock()
	c.retire()
	return nil
}

func (s *service) SetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	if txnOp != nil && !client.RequireAutoIncrEpochFenceCommit(txnOp) {
		return moerr.NewNotSupported(ctx, "transaction operator cannot enforce AUTO_INCREMENT epochs")
	}
	var (
		txnKey           string
		ownedCreate      bool
		createCache      incrTableCache
		createEpoch      uint32
		createGeneration uint64
		createResetKey   privateResetKey
		staleCreateCache incrTableCache
		trackGeneration  bool
	)

	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	s.builders.Add(1)
	if txnOp != nil {
		txnKey = string(txnOp.Txn().ID)
		ownedCreate = s.ownsCreateLocked(txnKey, tableID)
		if ownedCreate {
			createResetKey = privateResetKey{txnID: txnKey, tableID: tableID}
			staleCreateCache = s.mu.createdResets[createResetKey]
			delete(s.mu.createdResets, createResetKey)
			createCache = s.mu.tables[tableID]
			if createCache != nil {
				createEpoch = createCache.epoch()
				s.startGenerationBuildLocked(tableID)
				trackGeneration = true
				createGeneration = s.bumpGenerationLocked(tableID)
			}
		}
	}
	s.mu.Unlock()
	defer s.builders.Done()
	if trackGeneration {
		defer s.finishGenerationBuild(tableID)
	}
	if staleCreateCache != nil {
		staleCreateCache.retire()
	}

	if ownedCreate {
		if createCache == nil {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	} else {
		if err := s.Reload(ctx, tableID); err != nil {
			return err
		}
	}

	// ALTER TABLE AUTO_INCREMENT explicitly resets the next value. The caller
	// has already checked table data and holds the DDL lock, so bypass the
	// store-level monotonic guard that protects normal pre-allocation updates.
	if err := s.allocator.forceSetOffset(ctx, tableID, colName, offset, txnOp); err != nil {
		return err
	}
	if txnOp == nil {
		return nil
	}

	cols, err := s.store.GetColumns(ctx, tableID, txnOp)
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		return moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}

	if ownedCreate {
		// CREATE TABLE (including clone/copy ALTER) is tracked by
		// handleCreatesLocked. Publish the post-reset cache through that path so
		// the committed table cannot retain its pre-reset range.
		replacement, err := newTableCache(
			ctx,
			s.sid,
			tableID,
			createEpoch,
			cols,
			s.cfg,
			s.allocator,
			txnOp,
			false,
		)
		if err != nil {
			return err
		}

		s.mu.Lock()
		if s.mu.closed ||
			!s.ownsCreateLocked(txnKey, tableID) ||
			s.mu.generation[tableID] != createGeneration ||
			s.mu.tables[tableID] != createCache {
			s.mu.Unlock()
			replacement.retire()
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		s.mu.tables[tableID] = replacement
		s.mu.createdResets[createResetKey] = createCache
		s.mu.Unlock()
		return nil
	}

	private := newLazyPrivateTableCache(
		tableID,
		cols,
		func(buildCtx context.Context) (incrTableCache, error) {
			return s.buildPrivateTableCache(
				buildCtx,
				func() (incrTableCache, error) {
					return newTableCache(
						buildCtx, s.sid, tableID, 0, cols, s.cfg, s.allocator, txnOp, false)
				})
		})
	if err := s.installPrivateReset(ctx, tableID, txnOp, private); err != nil {
		return err
	}
	return nil
}

func (s *service) ownsCreateLocked(txnKey string, tableID uint64) bool {
	for _, id := range s.mu.creates[txnKey] {
		if id == tableID {
			return true
		}
	}
	return false
}

func (s *service) startGenerationBuildLocked(tableID uint64) uint64 {
	s.mu.generationBuilds[tableID]++
	return s.mu.generation[tableID]
}

func (s *service) finishGenerationBuild(tableID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finishGenerationBuildLocked(tableID)
}

func (s *service) finishGenerationBuildLocked(tableID uint64) {
	if s.mu.generationBuilds[tableID] <= 1 {
		delete(s.mu.generationBuilds, tableID)
		delete(s.mu.generation, tableID)
	} else {
		s.mu.generationBuilds[tableID]--
	}
}

func (s *service) invalidateCommittedBuildLocked(tableID uint64) {
	if build := s.mu.committedBuilds[tableID]; build != nil {
		delete(s.mu.committedBuilds, tableID)
		close(build.ready)
	}
}

func (s *service) bumpGenerationLocked(tableID uint64) uint64 {
	s.invalidateCommittedBuildLocked(tableID)
	if s.mu.generationBuilds[tableID] == 0 {
		delete(s.mu.generation, tableID)
		return 0
	}
	s.mu.generation[tableID]++
	return s.mu.generation[tableID]
}

func (s *service) buildPrivateTableCache(
	ctx context.Context,
	build func() (incrTableCache, error),
) (incrTableCache, error) {
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	s.builders.Add(1)
	s.mu.Unlock()
	defer s.builders.Done()

	cache, err := build()
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	closed := s.mu.closed
	s.mu.Unlock()
	if closed {
		cache.retire()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return cache, nil
}

func (s *service) DiscardOffsetReset(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) error {
	if txnOp == nil {
		return nil
	}
	key := privateResetKey{txnID: string(txnOp.Txn().ID), tableID: tableID}
	s.mu.Lock()
	registration := s.mu.privateCallbacks[key]
	s.mu.Unlock()
	if registration != nil {
		<-registration.ready
	}
	s.mu.Lock()
	private := s.mu.private[key]
	delete(s.mu.private, key)
	previous := s.mu.createdResets[key]
	delete(s.mu.createdResets, key)
	var current incrTableCache
	if previous != nil && s.ownsCreateLocked(key.txnID, tableID) {
		current = s.mu.tables[tableID]
		s.bumpGenerationLocked(tableID)
		s.mu.tables[tableID] = previous
		previous = nil
	}
	s.mu.Unlock()
	if private != nil {
		private.retire()
	}
	if current != nil {
		current.retire()
	}
	if previous != nil {
		previous.retire()
	}
	return nil
}

func (s *service) Close() {
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return
	}
	s.mu.closed = true
	for tableID := range s.mu.committedBuilds {
		s.invalidateCommittedBuildLocked(tableID)
	}
	s.mu.Unlock()

	s.stopper.Stop()
	s.inserts.Wait()
	s.builders.Wait()

	s.mu.Lock()
	tables := make([]incrTableCache, 0, len(s.mu.tables)+len(s.mu.private)+len(s.mu.createdResets))
	for _, tc := range s.mu.tables {
		tables = append(tables, tc)
	}
	for _, tc := range s.mu.private {
		tables = append(tables, tc)
	}
	for _, tc := range s.mu.createdResets {
		tables = append(tables, tc)
	}
	s.mu.private = make(map[privateResetKey]incrTableCache)
	s.mu.privateCallbacks = make(map[privateResetKey]*privateResetRegistration)
	s.mu.createdResets = make(map[privateResetKey]incrTableCache)
	s.mu.generation = make(map[uint64]uint64)
	s.mu.generationBuilds = make(map[uint64]uint64)
	s.mu.Unlock()
	for _, tc := range tables {
		tc.retire()
	}

	s.allocator.close()

	// A canceled caller can leave an accepted action behind. Any cleanup
	// skipped while it was active must get a final opportunity after drain.
	ctx, cancel := context.WithTimeoutCause(context.Background(), 30*time.Second, moerr.CauseDestroyTables)
	defer cancel()
	s.destroyTablesOnce(ctx)
	s.mu.Lock()
	pending := len(s.mu.destroyed)
	s.mu.Unlock()
	if pending != 0 {
		s.logger.Warn("auto increment cleanup incomplete at shutdown", zap.Int("pending", pending))
	}
	s.store.Close()
}

func (s *service) acquireTableCacheForEpoch(
	ctx context.Context,
	tableID uint64,
	autoIncrEpoch uint32,
	txnOp client.TxnOperator,
) (incrTableCache, error) {
	if txnOp != nil {
		key := privateResetKey{txnID: string(txnOp.Txn().ID), tableID: tableID}
		s.mu.Lock()
		if s.mu.closed {
			s.mu.Unlock()
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		if _, deleted := s.mu.destroyed[tableID]; deleted {
			s.mu.Unlock()
			return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
		}
		if private, ok := s.mu.private[key]; ok {
			// A reset cache is transaction-private and authoritative while it
			// exists. Never mask a private-cache error by falling back to a
			// committed AUTO_INCREMENT epoch cache.
			private.acquire()
			s.mu.Unlock()
			return private, nil
		}
		s.mu.Unlock()
	}
	return s.getCommittedTableCacheForEpoch(ctx, tableID, autoIncrEpoch, txnOp)
}

func (s *service) installPrivateReset(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
	private incrTableCache,
) error {
	key := privateResetKey{txnID: string(txnOp.Txn().ID), tableID: tableID}
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		private.retire()
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	registration := s.mu.privateCallbacks[key]
	owner := registration == nil
	if owner {
		registration = &privateResetRegistration{ready: make(chan struct{})}
		s.mu.privateCallbacks[key] = registration
	}
	s.mu.Unlock()

	if owner {
		if err := s.appendPrivateResetCallback(txnOp, privateResetCallback{
			key:          key,
			registration: registration,
		}); err != nil {
			s.mu.Lock()
			if s.mu.privateCallbacks[key] == registration {
				delete(s.mu.privateCallbacks, key)
			}
			s.mu.Unlock()
			close(registration.ready)
			private.retire()
			return err
		}
	} else {
		<-registration.ready
	}

	s.mu.Lock()
	if s.mu.closed || s.mu.privateCallbacks[key] != registration {
		s.mu.Unlock()
		if owner {
			close(registration.ready)
		}
		private.retire()
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	old := s.mu.private[key]
	s.mu.private[key] = private
	s.mu.Unlock()
	if owner {
		close(registration.ready)
	}
	if old != nil {
		old.retire()
	}
	return nil
}

func (s *service) appendPrivateResetCallback(
	txnOp client.TxnOperator,
	callback privateResetCallback,
) (err error) {
	defer func() {
		if recover() != nil {
			err = moerr.NewTxnNeedRetryWithDefChanged(context.Background())
		}
	}()
	txnOp.AppendEventCallback(
		client.ClosedEvent,
		client.NewTxnEventCallbackWithValue(s.privateResetClosed, callback),
	)
	return nil
}

func (s *service) privateResetClosed(
	_ context.Context,
	_ client.TxnOperator,
	_ client.TxnEvent,
	v any,
) error {
	callback := v.(privateResetCallback)
	<-callback.registration.ready
	s.mu.Lock()
	private := s.mu.private[callback.key]
	delete(s.mu.private, callback.key)
	if s.mu.privateCallbacks[callback.key] == callback.registration {
		delete(s.mu.privateCallbacks, callback.key)
	}
	s.mu.Unlock()
	if private != nil {
		private.retire()
	}
	return nil
}

func (s *service) txnEpochCacheClosed(
	_ context.Context,
	_ client.TxnOperator,
	event client.TxnEvent,
	v any,
) error {
	callback := v.(txnEpochCacheCallback)
	<-callback.registration.ready
	if event.Txn.Status == txn.TxnStatus_Committed {
		return nil
	}

	s.mu.Lock()
	if s.mu.tables[callback.tableID] != callback.cache {
		s.mu.Unlock()
		return nil
	}
	s.bumpGenerationLocked(callback.tableID)
	delete(s.mu.tables, callback.tableID)
	s.mu.Unlock()
	callback.cache.retire()
	return nil
}

func (s *service) doCreateLocked(
	tableID uint64,
	c incrTableCache,
	txnID []byte) error {
	s.mu.tables[tableID] = c
	if s.logger.Enabled(zap.InfoLevel) {
		s.logger.Info(
			"incrservice.cache.created",
			zap.Uint64("table-id", tableID),
			zap.String("txn", hex.EncodeToString(txnID)),
		)
	}
	return nil
}

func (s *service) getCommittedTableCache(
	ctx context.Context,
	tableID uint64,
) (incrTableCache, error) {
	c, err := s.acquireCommittedTableCache(ctx, tableID)
	if err == nil {
		c.release()
	}
	return c, err
}

func (s *service) getCommittedTableCacheForEpoch(
	ctx context.Context,
	tableID uint64,
	autoIncrEpoch uint32,
	txnOp client.TxnOperator,
) (incrTableCache, error) {
	return s.acquireOrBuildCommittedCache(ctx, tableID, &autoIncrEpoch, txnOp)
}

func (s *service) acquireOrBuildCommittedCache(
	ctx context.Context,
	tableID uint64,
	epoch *uint32,
	txnOp client.TxnOperator,
) (incrTableCache, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if s.mu.closed {
			s.mu.Unlock()
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		if c := s.mu.tables[tableID]; c != nil {
			if epoch == nil || c.epoch() == *epoch {
				c.acquire()
				s.mu.Unlock()
				return c, nil
			}
			if c.epoch() > *epoch {
				s.mu.Unlock()
				return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
		}
		if _, deleted := s.mu.destroyed[tableID]; deleted {
			s.mu.Unlock()
			return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
		}
		if build := s.mu.committedBuilds[tableID]; build != nil {
			if epoch != nil && *epoch < build.epoch {
				s.mu.Unlock()
				return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
			if epoch != nil && *epoch > build.epoch && !build.allocating {
				// A metadata read can be superseded without abandoning a
				// reservation. Once allocation begins, let its owner publish
				// before any epoch replacement reserves another range. Revoke
				// build ownership here; reserve generation changes for hard
				// invalidation of all active builders.
				s.invalidateCommittedBuildLocked(tableID)
			} else {
				s.mu.Unlock()
				select {
				case <-build.ready:
					continue
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
		}

		build := &committedCacheBuild{ready: make(chan struct{})}
		if epoch != nil {
			build.epoch = *epoch
		}
		s.mu.committedBuilds[tableID] = build
		generation := s.startGenerationBuildLocked(tableID)
		s.builders.Add(1)
		s.mu.Unlock()

		cache, err := s.buildCommittedCache(ctx, tableID, generation, build, epoch, txnOp)
		if cache != nil || err != nil {
			return cache, err
		}
		// An epochless metadata reader lost admission to a newer builder.
		// Its build has finished; rejoin admission for the winning cache.
	}
}

func (s *service) buildCommittedCache(
	ctx context.Context,
	tableID uint64,
	generation uint64,
	build *committedCacheBuild,
	epoch *uint32,
	txnOp client.TxnOperator,
) (incrTableCache, error) {
	defer s.builders.Done()
	defer func() {
		s.mu.Lock()
		if s.mu.committedBuilds[tableID] == build {
			s.invalidateCommittedBuildLocked(tableID)
		}
		s.finishGenerationBuildLocked(tableID)
		s.mu.Unlock()
	}()

	cols, err := s.store.GetColumns(ctx, tableID, nil)
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	if s.mu.closed || s.mu.generation[tableID] != generation {
		s.mu.Unlock()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if s.mu.committedBuilds[tableID] != build {
		s.mu.Unlock()
		if epoch == nil {
			return nil, nil
		}
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if current := s.mu.tables[tableID]; current != nil {
		if epoch == nil || current.epoch() == *epoch {
			current.acquire()
			s.mu.Unlock()
			return current, nil
		}
		if current.epoch() > *epoch {
			s.mu.Unlock()
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	}
	build.allocating = true
	s.mu.Unlock()

	replacement, err := newTableCache(
		ctx, s.sid, tableID, build.epoch, cols, s.cfg, s.allocator, nil, true,
	)
	if err != nil {
		return nil, err
	}
	var registration *privateResetRegistration
	if txnOp != nil {
		registration = &privateResetRegistration{ready: make(chan struct{})}
		callback := txnEpochCacheCallback{
			tableID:      tableID,
			cache:        replacement,
			registration: registration,
		}
		if err := s.appendTxnEpochCacheCallback(txnOp, callback); err != nil {
			close(registration.ready)
			replacement.retire()
			return nil, err
		}
		defer close(registration.ready)
	}

	s.mu.Lock()
	if s.mu.closed || s.mu.generation[tableID] != generation {
		s.mu.Unlock()
		replacement.retire()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if _, deleted := s.mu.destroyed[tableID]; deleted {
		s.mu.Unlock()
		replacement.retire()
		return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}
	current := s.mu.tables[tableID]
	if current != nil {
		if epoch == nil || current.epoch() == *epoch {
			current.acquire()
			s.mu.Unlock()
			replacement.retire()
			return current, nil
		}
		if current.epoch() > *epoch {
			s.mu.Unlock()
			replacement.retire()
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	}
	s.doCreateLocked(tableID, replacement, nil)
	replacement.acquire()
	s.mu.Unlock()
	if current != nil {
		current.retire()
	}
	return replacement, nil
}

func (s *service) appendTxnEpochCacheCallback(
	txnOp client.TxnOperator,
	callback txnEpochCacheCallback,
) (err error) {
	defer func() {
		if recover() != nil {
			err = moerr.NewTxnNeedRetryWithDefChanged(context.Background())
		}
	}()
	txnOp.AppendEventCallback(
		client.ClosedEvent,
		client.NewTxnEventCallbackWithValue(s.txnEpochCacheClosed, callback),
	)
	return nil
}

func (s *service) acquireCommittedTableCache(
	ctx context.Context,
	tableID uint64,
) (incrTableCache, error) {
	return s.acquireOrBuildCommittedCache(ctx, tableID, nil, nil)
}

func (s *service) txnClosed(ctx context.Context, txnOp client.TxnOperator, event client.TxnEvent, v any) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.handleCreatesLocked(event.Txn)
	s.handleDeletesLocked(event.Txn)
	return nil
}

func (s *service) handleCreatesLocked(txnMeta txn.TxnMeta) {
	key := string(txnMeta.ID)
	tables, ok := s.mu.creates[key]
	if !ok {
		return
	}

	for _, id := range tables {
		resetKey := privateResetKey{txnID: key, tableID: id}
		if previous := s.mu.createdResets[resetKey]; previous != nil {
			previous.retire()
			delete(s.mu.createdResets, resetKey)
		}
		if tc, ok := s.mu.tables[id]; ok {
			if txnMeta.Status == txn.TxnStatus_Committed {
				tc.commit()
			} else {
				tc.retire()
				delete(s.mu.tables, id)
				s.logger.Info(
					"incrservice.cache.destroyed",
					zap.Uint64("table-id", id),
					zap.String("txn", hex.EncodeToString(txnMeta.ID)),
				)
			}
		}
	}

	delete(s.mu.creates, key)
}

func (s *service) handleDeletesLocked(txnMeta txn.TxnMeta) {
	key := string(txnMeta.ID)
	tables, ok := s.mu.deletes[key]
	if !ok {
		return
	}

	if txnMeta.Status == txn.TxnStatus_Committed {
		for _, ctx := range tables {
			s.bumpGenerationLocked(ctx.tableID)
			if _, exists := s.mu.destroyed[ctx.tableID]; !exists {
				s.mu.destroyed[ctx.tableID] = ctx
			}
			if tc, ok := s.mu.tables[ctx.tableID]; ok {
				tc.retire()
				delete(s.mu.tables, ctx.tableID)
				s.logger.Info(
					"incrservice.cache.deleted",
					zap.Uint64("table-id", ctx.tableID),
					zap.String("txn", hex.EncodeToString(txnMeta.ID)),
				)
			}
			for key, tc := range s.mu.private {
				if key.tableID == ctx.tableID {
					tc.retire()
					delete(s.mu.private, key)
				}
			}
			for key, tc := range s.mu.createdResets {
				if key.tableID == ctx.tableID {
					tc.retire()
					delete(s.mu.createdResets, key)
				}
			}
		}
	}
	delete(s.mu.deletes, key)
}

func (s *service) getTableCache(tableID uint64) incrTableCache {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.mu.tables[tableID]
}

func (s *service) destroyTables(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(lazyDeleteInterval):
			s.destroyTablesOnce(ctx)
		}
	}
}

func (s *service) destroyTablesOnce(ctx context.Context) {
	s.mu.Lock()
	deletes := make([]deleteCtx, 0, len(s.mu.destroyed))
	for _, dc := range s.mu.destroyed {
		if s.mu.generationBuilds[dc.tableID] != 0 ||
			(s.allocator != nil && s.allocator.tableBusy(dc.tableID)) {
			continue
		}
		deletes = append(deletes, dc)
	}
	s.mu.Unlock()

	for _, dc := range deletes {
		if ctx.Err() != nil {
			break
		}
		deleteCtx, cancel := context.WithTimeoutCause(defines.AttachAccountId(ctx, dc.accountID), time.Second*30, moerr.CauseDestroyTables)
		commitTS, err := s.store.Delete(deleteCtx, dc.tableID, dc.commitTS)
		cancel()
		s.mu.Lock()
		if err == nil {
			delete(s.mu.destroyed, dc.tableID)
		} else if !commitTS.IsEmpty() {
			dc.commitTS = commitTS
			s.mu.destroyed[dc.tableID] = dc
		}
		s.mu.Unlock()
	}
}

type deleteCtx struct {
	commitTS  timestamp.Timestamp
	accountID uint32
	tableID   uint64
}

func newDeleteCtx(ctx context.Context, tableID uint64) (deleteCtx, error) {
	accountId, err := getAccountID(ctx)
	if err != nil {
		return deleteCtx{}, err
	}
	return deleteCtx{
		tableID:   tableID,
		accountID: accountId,
	}, nil
}
