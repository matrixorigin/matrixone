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
	// Updated with each replacement under service.mu. The callback is
	// registered only once, even for multiple ALTERs in one transaction.
	resetEpoch uint32
	promotion  *cacheBuildKey
}

// Keep the epoch fence only while there are builders that could have
// observed the pre-commit state. Reload still fences every generation.
type generationBuilds struct {
	count    uint64
	minEpoch uint32
}

type privateResetCallback struct {
	key          privateResetKey
	registration *privateResetRegistration
}

// Reload fences builders independently of the catalog epoch. A stalled
// builder must not hold up a caller that observes either kind of change.
type cacheBuildKey struct {
	tableID, generation uint64
	epoch               uint32
}

type service struct {
	sid       string
	logger    *log.MOLogger
	cfg       Config
	store     IncrValueStore
	allocator valueAllocator
	stopper   *stopper.Stopper
	builders  sync.WaitGroup

	buildCtx    context.Context
	buildCancel context.CancelFunc

	mu struct {
		sync.Mutex
		closed           bool
		destroyed        map[uint64]deleteCtx
		tables           map[uint64]incrTableCache
		generation       map[uint64]uint64
		generationBuilds map[uint64]generationBuilds
		coldBuilds       map[cacheBuildKey]*tableCacheBuild
		private          map[privateResetKey]incrTableCache
		privateCallbacks map[privateResetKey]*privateResetRegistration
		createdResets    map[privateResetKey]incrTableCache
		creators         map[uint64]string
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
		sid:     sid,
		logger:  logger,
		cfg:     cfg,
		store:   store,
		stopper: stopper.NewStopper("incr-service", stopper.WithLogger(getLogger(sid).RawLogger())),
	}
	s.buildCtx, s.buildCancel = context.WithCancel(context.Background())
	s.allocator = newValueAllocator(s.buildCtx, sid, store)
	s.mu.destroyed = make(map[uint64]deleteCtx)
	s.mu.tables = make(map[uint64]incrTableCache, 1024)
	s.mu.generation = make(map[uint64]uint64, 1024)
	s.mu.generationBuilds = make(map[uint64]generationBuilds)
	s.mu.coldBuilds = make(map[cacheBuildKey]*tableCacheBuild)
	s.mu.private = make(map[privateResetKey]incrTableCache)
	s.mu.privateCallbacks = make(map[privateResetKey]*privateResetRegistration)
	s.mu.createdResets = make(map[privateResetKey]incrTableCache)
	s.mu.creators = make(map[uint64]string)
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

	id := txnOp.Txn().ID
	key := string(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mu.creates[key] = append(s.mu.creates[key], tableID)
	s.mu.creators[tableID] = key
	s.bumpGenerationLocked(tableID)
	return s.doCreateLocked(tableID, c, id)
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
	} else if c := s.acquireResetCache(ctx, oldTableID, string(txnOp.Txn().ID)); c != nil {
		defer c.release()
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

// A DELETE rewritten to TRUNCATE carries the transaction's next value to
// the replacement table. An ALTER in this transaction supersedes the public
// range even before its first INSERT.
func (s *service) acquireResetCache(ctx context.Context, tableID uint64, txnID string) incrTableCache {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.mu.private[privateResetKey{txnID: txnID, tableID: tableID}]
	if c == nil {
		// A peer may have reset the allocator since this CN last used it.
		// Without a matching source epoch, retain GetColumns' stored offset.
		view, known := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch)
		c = s.mu.tables[tableID]
		if c == nil || !known || c.epoch() != view.epoch {
			return nil
		}
	}
	c.acquire()
	return c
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
) (uint64, error) {
	ts, err := s.acquireTableCacheForEpoch(
		ctx,
		tableID,
		autoIncrEpoch,
		txnOp)
	if err != nil {
		return 0, err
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

type autoIncrementEpochKey struct{}
type autoIncrementEpoch struct {
	epoch uint32
	txnID string
}

// WithAutoIncrementEpoch identifies the catalog generation visible to an
// allocator operation. INPLACE resets supply the successor generation, whereas
// COPY/clone seed a new table without advancing its generation.
func WithAutoIncrementEpoch(ctx context.Context, epoch uint32, op client.TxnOperator) context.Context {
	v := autoIncrementEpoch{epoch: epoch}
	if op != nil {
		v.txnID = string(op.Txn().ID)
	}
	return context.WithValue(ctx, autoIncrementEpochKey{}, v)
}

func (s *service) CurrentValue(ctx context.Context, tableID uint64, col string) (uint64, error) {
	view, known := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch)
	var cols []AutoColumn
	s.mu.Lock()
	key := cacheBuildKey{tableID: tableID, generation: s.mu.generation[tableID], epoch: view.epoch}
	cache, build, err := s.lookupCurrentLocked(ctx, key, view.txnID, known)
	if cache == nil && build == nil && err == nil {
		// Keep the epoch and reload fences live across the unlocked read.
		// A concurrent INSERT can advance the store by an entire block.
		s.startGenerationBuildLocked(tableID)
		s.builders.Add(1)
		s.mu.Unlock()
		readCtx, cancel := context.WithTimeoutCause(ctx, defaultAllocateTimeout, nil)
		stop := context.AfterFunc(s.buildCtx, cancel)
		cols, err = s.store.GetColumns(readCtx, tableID, nil)
		stop()
		cancel()
		s.mu.Lock()
		if callerErr := ctx.Err(); callerErr != nil {
			err = callerErr
		} else if s.mu.closed {
			err = moerr.NewTxnNeedRetryWithDefChanged(ctx)
		} else if err == nil {
			cache, build, err = s.lookupCurrentLocked(ctx, key, view.txnID, known)
		}
		s.finishGenerationBuildLocked(tableID)
		s.builders.Done()
	}
	if cache != nil {
		cache.acquire()
	}
	s.mu.Unlock()
	if err != nil {
		return 0, err
	}
	if build != nil {
		cache, err = s.waitForBuild(ctx, tableID, build)
		if err != nil {
			return 0, err
		}
	}
	if cache != nil {
		defer cache.release()
		return cache.currentValue(ctx, tableID, col)
	}
	if len(cols) == 0 {
		return 0, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}
	return nextColumnValue(cols, col), nil
}

// Metadata may join an existing reservation but must never start one.
func (s *service) lookupCurrentLocked(ctx context.Context, key cacheBuildKey, txnID string, known bool) (incrTableCache, *tableCacheBuild, error) {
	id := key.tableID
	if s.mu.closed || s.mu.generation[id] != key.generation {
		return nil, nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	owner, creating := s.mu.creators[id]
	if _, deleted := s.mu.destroyed[id]; deleted || (creating && owner != txnID) {
		return nil, nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", id))
	}
	if private := s.mu.private[privateResetKey{txnID: txnID, tableID: id}]; private != nil {
		return private, nil, nil
	}
	cache := s.mu.tables[id]
	if !known {
		return cache, nil, nil
	}
	if key.epoch < s.mu.generationBuilds[id].minEpoch {
		return nil, nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if cache != nil && cache.epoch() != key.epoch {
		if cache.epoch() > key.epoch || creating {
			return nil, nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		cache = nil
	}
	if build := s.mu.coldBuilds[key]; build != nil {
		return nil, build, nil
	}
	return cache, nil, nil
}

func nextColumnValue(cols []AutoColumn, name string) uint64 {
	for _, col := range cols {
		if col.ColName == name {
			return getNext(col.Offset, 1, int(col.Step))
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

	if txnOp != nil {
		txnKey = string(txnOp.Txn().ID)
	}
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	s.builders.Add(1)
	if txnOp != nil {
		ownedCreate = s.ownsCreateLocked(txnKey, tableID)
		if ownedCreate {
			createResetKey = privateResetKey{txnID: txnKey, tableID: tableID}
			staleCreateCache = s.mu.createdResets[createResetKey]
			delete(s.mu.createdResets, createResetKey)
			createCache = s.mu.tables[tableID]
			if createCache != nil {
				createEpoch = createCache.epoch()
				if view, ok := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch); ok {
					createEpoch = view.epoch
				}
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
	}

	// ALTER TABLE AUTO_INCREMENT explicitly resets the next value. The caller
	// has already checked table data and holds the DDL lock, so bypass the
	// store-level monotonic guard that protects normal pre-allocation updates.
	if err := s.allocator.forceSetOffset(ctx, tableID, colName, offset, txnOp); err != nil {
		return err
	}
	if txnOp == nil {
		return s.Reload(ctx, tableID)
	}

	cols, err := s.store.GetColumns(ctx, tableID, txnOp)
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		return moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}

	if err := verifyResetOffset(ctx, tableID, cols, colName, offset); err != nil {
		return err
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

	// Stamp both the table and its columns now. On commit, refills must
	// validate the reset epoch even after the private transaction is gone.
	view, _ := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch)
	key := privateResetKey{txnID: txnKey, tableID: tableID}
	var private incrTableCache
	private = newLazyPrivateTableCache(
		tableID,
		cols,
		func(buildCtx context.Context) (incrTableCache, error) {
			return s.buildPrivateTableCache(
				buildCtx,
				func() (incrTableCache, error) {
					cache, err := newTableCache(
						buildCtx, s.sid, tableID, view.epoch, cols, s.cfg, s.allocator, txnOp, false)
					if err == nil && view.epoch != 0 {
						s.registerPromotion(key, private, cache)
					}
					return cache, err
				})
		})
	if err := s.installPrivateReset(ctx, tableID, txnOp, private); err != nil {
		return err
	}
	return nil
}

// A zero-row UPDATE may mean either an unchanged offset or a missing
// allocator row (for example after a rename). Verify the in-transaction
// readback before publishing a cache or advancing the catalog generation.
func verifyResetOffset(ctx context.Context, tableID uint64, cols []AutoColumn, name string, offset uint64) error {
	matched := false
	for _, col := range cols {
		if col.ColName != name {
			continue
		}
		if matched || col.Offset != offset {
			return moerr.NewInternalErrorf(ctx, "invalid AUTO_INCREMENT reset for table %d column %q", tableID, name)
		}
		matched = true
	}
	if !matched {
		return moerr.NewInternalErrorf(ctx, "missing AUTO_INCREMENT column %q for table %d", name, tableID)
	}
	return nil
}

func (s *service) ownsCreateLocked(txnKey string, tableID uint64) bool {
	owner, ok := s.mu.creators[tableID]
	return ok && owner == txnKey
}

func (s *service) startGenerationBuildLocked(tableID uint64) {
	builds := s.mu.generationBuilds[tableID]
	builds.count++
	s.mu.generationBuilds[tableID] = builds
}

func (s *service) finishGenerationBuild(tableID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.finishGenerationBuildLocked(tableID)
}

func (s *service) finishGenerationBuildLocked(tableID uint64) {
	builds := s.mu.generationBuilds[tableID]
	if builds.count <= 1 {
		delete(s.mu.generationBuilds, tableID)
		delete(s.mu.generation, tableID)
	} else {
		builds.count--
		s.mu.generationBuilds[tableID] = builds
	}
}

func (s *service) bumpGenerationLocked(tableID uint64) uint64 {
	if s.mu.generationBuilds[tableID].count == 0 {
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

// The catalog can expose the new epoch before ClosedEvent runs. Once
// private DML has reserved its first block, same-epoch readers must join
// this publication instead of reserving the next block during that gap.
func (s *service) registerPromotion(owner privateResetKey, private, cache incrTableCache) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mu.closed || s.mu.private[owner] != private {
		return
	}
	id := owner.tableID
	key := cacheBuildKey{tableID: id, generation: s.mu.generation[id], epoch: cache.epoch()}
	if s.mu.coldBuilds[key] == nil {
		s.startGenerationBuildLocked(id)
		s.mu.coldBuilds[key] = &tableCacheBuild{ready: make(chan struct{}), cache: cache}
		s.mu.privateCallbacks[owner].promotion = &key
	}
}

func (s *service) finishBuildLocked(key cacheBuildKey) {
	build := s.mu.coldBuilds[key]
	delete(s.mu.coldBuilds, key)
	s.finishGenerationBuildLocked(key.tableID)
	close(build.ready)
}

// Commit publishes under the same lock before waking waiters. On rollback,
// discard, replacement or shutdown, their cache identity check fails.
func (s *service) removePrivateLocked(key privateResetKey) incrTableCache {
	private := s.mu.private[key]
	delete(s.mu.private, key)
	if reg := s.mu.privateCallbacks[key]; reg != nil && reg.promotion != nil {
		s.finishBuildLocked(*reg.promotion)
		reg.promotion = nil
	}
	return private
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
	private := s.removePrivateLocked(key)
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
	s.mu.Unlock()

	s.buildCancel()
	s.stopper.Stop()
	s.builders.Wait()

	s.mu.Lock()
	tables := make([]incrTableCache, 0, len(s.mu.tables)+len(s.mu.private)+len(s.mu.createdResets))
	for _, tc := range s.mu.tables {
		tables = append(tables, tc)
	}
	for key := range s.mu.private {
		tables = append(tables, s.removePrivateLocked(key))
	}
	for _, tc := range s.mu.createdResets {
		tables = append(tables, tc)
	}
	s.mu.private = make(map[privateResetKey]incrTableCache)
	s.mu.privateCallbacks = make(map[privateResetKey]*privateResetRegistration)
	s.mu.createdResets = make(map[privateResetKey]incrTableCache)
	s.mu.generation = make(map[uint64]uint64)
	s.mu.generationBuilds = make(map[uint64]generationBuilds)
	s.mu.Unlock()
	for _, tc := range tables {
		tc.retire()
	}

	s.allocator.close()
	s.store.Close()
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
	old := s.removePrivateLocked(key)
	view, _ := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch)
	registration.resetEpoch = view.epoch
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
	event client.TxnEvent,
	v any,
) error {
	callback := v.(privateResetCallback)
	<-callback.registration.ready
	s.mu.Lock()
	if s.mu.privateCallbacks[callback.key] != callback.registration {
		s.mu.Unlock()
		return nil
	}
	private := s.mu.private[callback.key]
	// Keep the committed range usable until the reset actually commits.
	// A failed statement may have already discarded its private reset.
	var stale incrTableCache
	if private != nil && event.Txn.Status == txn.TxnStatus_Committed {
		id := callback.key.tableID
		epoch := callback.registration.resetEpoch
		// Unlock precedes ClosedEvent. Another transaction can already be
		// building or using the successor's range on this CN.
		if epoch == 0 {
			// Callers without a catalog epoch require a full invalidation.
			s.bumpGenerationLocked(id)
		} else if builds, ok := s.mu.generationBuilds[id]; ok {
			builds.minEpoch = max(builds.minEpoch, epoch)
			s.mu.generationBuilds[id] = builds
		}
		if c := s.mu.tables[id]; c != nil && (epoch == 0 || c.epoch() < epoch) {
			stale = c
			delete(s.mu.tables, id)
		}
		// A private INSERT advanced the durable offset by an entire block.
		// Transfer the unused suffix, without allocating on ALTER alone or
		// replacing an already published successor.
		_, dropped := s.mu.destroyed[id]
		if key := callback.registration.promotion; key != nil && !dropped &&
			s.mu.tables[id] == nil && !s.staleBuildLocked(*key) {
			if cache := private.(*lazyPrivateTableCache).detach(); cache != nil {
				cache.commit()
				s.mu.tables[id] = cache
			}
			private = nil
		}
	}
	s.removePrivateLocked(callback.key)
	delete(s.mu.privateCallbacks, callback.key)
	s.mu.Unlock()
	if private != nil {
		private.retire()
	}
	if stale != nil {
		stale.retire()
	}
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

func (s *service) acquireTableCacheForEpoch(
	ctx context.Context,
	tableID uint64,
	autoIncrEpoch uint32,
	txnOp client.TxnOperator,
) (incrTableCache, error) {
	var txnID string
	if txnOp != nil {
		txnID = string(txnOp.Txn().ID)
	}
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if txnOp != nil {
		// Check ownership under the same lock as cold admission. An ALTER
		// must never join its own pending publication.
		if private := s.mu.private[privateResetKey{txnID: txnID, tableID: tableID}]; private != nil {
			private.acquire()
			s.mu.Unlock()
			return private, nil
		}
	}
	if owner, creating := s.mu.creators[tableID]; creating {
		if txnOp == nil || txnID != owner {
			s.mu.Unlock()
			return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
		}
		// An uncommitted table has no storage row visible to other txns.
		// Only its creator can use its current transaction-private range.
		cache := s.mu.tables[tableID]
		if cache == nil || cache.epoch() != autoIncrEpoch {
			s.mu.Unlock()
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		cache.acquire()
		s.mu.Unlock()
		return cache, nil
	}
	c, ok := s.mu.tables[tableID]
	var partial *tableCache
	if ok && c.epoch() == autoIncrEpoch {
		if tc, ok := c.(*tableCache); ok && tc.reserved < len(tc.cols) {
			partial = tc
		} else {
			c.acquire()
			s.mu.Unlock()
			return c, nil
		}
	}
	if ok && c.epoch() > autoIncrEpoch {
		s.mu.Unlock()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if _, ok := s.mu.destroyed[tableID]; ok {
		s.mu.Unlock()
		return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}
	// Lookup, admission and publication share s.mu, but no store I/O or
	// wait holds it. Only the leader may reserve a block for this key.
	key := cacheBuildKey{tableID: tableID, generation: s.mu.generation[tableID], epoch: autoIncrEpoch}
	if build := s.mu.coldBuilds[key]; build != nil {
		s.mu.Unlock()
		return s.waitForBuild(ctx, tableID, build)
	}
	build := &tableCacheBuild{ready: make(chan struct{})}
	s.mu.coldBuilds[key] = build
	if partial != nil {
		partial.acquire()
	}
	s.startGenerationBuildLocked(tableID)
	s.builders.Add(1)
	s.mu.Unlock()
	// Keep the initiating caller's values while the service owns cancellation.
	go func() {
		defer s.builders.Done()
		opCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		defer cancel()
		stop := context.AfterFunc(s.buildCtx, cancel)
		defer stop()

		if partial != nil {
			defer partial.release()
			build.cache, build.err = s.resumeTableCache(opCtx, key, partial)
		} else {
			build.cache, build.err = s.buildCommittedTableCache(opCtx, key)
		}
		s.mu.Lock()
		if s.mu.closed {
			build.err = moerr.NewTxnNeedRetryWithDefChanged(opCtx)
		}
		s.finishBuildLocked(key)
		s.mu.Unlock()
	}()
	return s.waitForBuild(ctx, tableID, build)
}

func (s *service) waitForBuild(ctx context.Context, tableID uint64, build *tableCacheBuild) (incrTableCache, error) {
	if err := build.wait(ctx); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mu.closed {
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return build.acquireLocked(ctx, s.mu.tables[tableID])
}

func (s *service) staleBuildLocked(key cacheBuildKey) bool {
	return s.mu.closed || s.mu.generation[key.tableID] != key.generation ||
		key.epoch < s.mu.generationBuilds[key.tableID].minEpoch
}

// Check before reserving and again before publishing. Neither the catalog
// read nor the allocation runs under the service mutex.
func (s *service) checkBuildLocked(ctx context.Context, key cacheBuildKey) (incrTableCache, error) {
	current := s.mu.tables[key.tableID]
	if s.staleBuildLocked(key) || (current != nil && current.epoch() > key.epoch) {
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if _, dropped := s.mu.destroyed[key.tableID]; dropped {
		return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", key.tableID))
	}
	if current != nil && current.epoch() == key.epoch {
		return current, nil
	}
	return nil, nil
}

func (s *service) resumeTableCache(ctx context.Context, key cacheBuildKey, cache *tableCache) (incrTableCache, error) {
	reserved, err := cache.reserveColumns(ctx, nil)
	s.mu.Lock()
	defer s.mu.Unlock()
	current, checkErr := s.checkBuildLocked(ctx, key)
	if checkErr != nil {
		return nil, checkErr
	}
	if current != cache {
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	cache.mu.Lock()
	cache.reserved = reserved
	cache.mu.Unlock()
	return cache, err
}

func (s *service) buildCommittedTableCache(ctx context.Context, key cacheBuildKey) (incrTableCache, error) {
	// The independent SQL transaction requires a deadline, including on reads.
	readCtx, cancel := context.WithTimeoutCause(ctx, defaultAllocateTimeout, nil)
	cols, err := s.store.GetColumns(readCtx, key.tableID, nil)
	cancel()
	if err != nil {
		return nil, err
	}
	if len(cols) == 0 {
		return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", key.tableID))
	}

	s.mu.Lock()
	current, err := s.checkBuildLocked(ctx, key)
	s.mu.Unlock()
	if current != nil || err != nil {
		return current, err
	}

	// Public ranges are verified and reserved in an independent store
	// transaction. Rolling back the calling DML must not retire its block.
	replacement, err := newTableCache(
		ctx, s.sid, key.tableID, key.epoch, cols, s.cfg, s.allocator, nil, true)
	if replacement == nil {
		return nil, err
	}

	s.mu.Lock()
	if current, err := s.checkBuildLocked(ctx, key); current != nil || err != nil {
		s.mu.Unlock()
		replacement.retire()
		return current, err
	}
	old := s.mu.tables[key.tableID]
	s.mu.tables[key.tableID] = replacement
	s.mu.Unlock()
	if old != nil {
		old.retire()
	}
	return replacement, err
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
		delete(s.mu.creators, id)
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
			// A prior ALTER callback may already have retired the old range.
			s.mu.destroyed[ctx.tableID] = ctx
			if tc, ok := s.mu.tables[ctx.tableID]; ok {
				tc.retire()
				delete(s.mu.tables, ctx.tableID)
				s.logger.Info(
					"incrservice.cache.deleted",
					zap.Uint64("table-id", ctx.tableID),
					zap.String("txn", hex.EncodeToString(txnMeta.ID)),
				)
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
			s.mu.Lock()
			deletes := make([]deleteCtx, 0, len(s.mu.destroyed))
			for _, ctx := range s.mu.destroyed {
				deletes = append(deletes, ctx)
			}
			s.mu.Unlock()

			for _, dc := range deletes {
				ctx, cancel := context.WithTimeoutCause(defines.AttachAccountId(ctx, dc.accountID), time.Second*30, moerr.CauseDestroyTables)
				commitTS, err := s.store.Delete(ctx, dc.tableID, dc.commitTS)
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
