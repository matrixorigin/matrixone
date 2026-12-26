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
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

var errColdBuildAbandoned = moerr.NewInternalErrorNoCtx("auto-increment build has no allocation waiters")

type privateResetKey struct {
	txnID   string
	tableID uint64
}

type privateResetGeneration struct {
	cache      incrTableCache
	resetEpoch uint32
}

type privateResetRegistration struct {
	ready chan struct{}
	// Updated with each replacement under service.mu. The callback is
	// registered only once, even for multiple ALTERs in one transaction.
	resetEpoch uint32
	promotion  *cacheBuildKey
	// previous contains live caches from earlier reset generations. A failed
	// statement restores its immediate predecessor instead of losing the last
	// successful reset in the transaction.
	previous []privateResetGeneration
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

type renameColumnOp struct {
	oldName  string
	newName  string
	colIndex int
	epoch    *uint32
}

func (op renameColumnOp) matches(col AutoColumn) bool {
	return (op.colIndex < 0 || col.ColIndex == op.colIndex) &&
		(sameColumnName(col.ColName, op.oldName) || sameColumnName(col.sqlName(), op.oldName))
}

func (op renameColumnOp) apply(col *AutoColumn) {
	col.ColName = op.newName
	col.catalogName = op.newName
}

// resolveKeys moves the renamed slot and any displaced legacy slots as one
// map. Only a displaced slot needs migration: unrelated physical keys may
// already reflect an earlier rename in the same ALTER, before catalog update.
func (op renameColumnOp) resolveKeys(cols []AutoColumn, matchName bool) bool {
	owners := make(map[string]int, len(cols))
	slots := make(map[int]struct{}, len(cols))
	target := -1
	for i, col := range cols {
		key := sqlcompat.ToLower(col.ColName)
		if _, exists := owners[key]; exists {
			return false
		}
		if _, exists := slots[col.ColIndex]; exists {
			return false
		}
		owners[key] = i
		slots[col.ColIndex] = struct{}{}
		if (op.colIndex < 0 || col.ColIndex == op.colIndex) && (!matchName || op.matches(col)) {
			if target >= 0 {
				return false
			}
			target = i
		}
	}
	if target < 0 {
		return false
	}
	// Plan the entire displacement chain before mutating any slot. The
	// renamed slot's original key may be reused to close a cycle.
	moves := map[int]string{target: op.newName}
	name := op.newName
	for {
		i, occupied := owners[name]
		if !occupied || i == target {
			break
		}
		if _, visited := moves[i]; visited {
			return false
		}
		name = sqlcompat.ToLower(cols[i].sqlName())
		moves[i] = name
	}
	for i, name := range moves {
		cols[i].ColName = name
		cols[i].catalogName = name
	}
	return true
}

type privateRenameState struct {
	ready             chan struct{}
	ops               []renameColumnOp
	private           incrTableCache
	build             *tableCacheBuild
	generation        uint64
	baseMinEpoch      uint32
	baseCache         incrTableCache
	transferFromEpoch bool
	baseSuperseded    bool
	epoch             uint32
	hasEpoch          bool
	resetGen          uint64
}

type renameColumnCallback struct {
	key   privateResetKey
	state *privateRenameState
}

// Reload fences builders independently of the catalog epoch. A stalled
// builder must not hold up a caller that observes either kind of change.
type cacheBuildKey struct {
	tableID, generation uint64
	epoch               uint32
}

// A committed cache build owns admission until publication or invalidation.
type committedCacheBuild struct {
	ready      chan struct{}
	epoch      uint32
	allocating bool
	cancel     context.CancelFunc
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
		committedBuilds  map[uint64]*committedCacheBuild
		private          map[privateResetKey]incrTableCache
		privateCallbacks map[privateResetKey]*privateResetRegistration
		createdResets    map[privateResetKey]incrTableCache
		creators         map[uint64]string
		creatorReady     map[uint64]chan struct{}
		creatorReloads   map[uint64]uint64
		renameStates     map[privateResetKey]*privateRenameState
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
	s.mu.committedBuilds = make(map[uint64]*committedCacheBuild)
	s.mu.private = make(map[privateResetKey]incrTableCache)
	s.mu.privateCallbacks = make(map[privateResetKey]*privateResetRegistration)
	s.mu.createdResets = make(map[privateResetKey]incrTableCache)
	s.mu.renameStates = make(map[privateResetKey]*privateRenameState)
	s.mu.creators = make(map[uint64]string)
	s.mu.creatorReady = make(map[uint64]chan struct{})
	s.mu.creatorReloads = make(map[uint64]uint64)
	s.mu.creates = make(map[string][]uint64, 1024)
	s.mu.deletes = make(map[string][]deleteCtx, 1024)
	journal, _ := store.(deleteJournal)
	if err := s.stopper.RunTask(func(ctx context.Context) {
		s.destroyTables(ctx, journal)
	}); err != nil {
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
	s.checkpointStatement(tableID, txnOp, true)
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
	s.mu.creatorReady[tableID] = make(chan struct{})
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
	key := privateResetKey{txnID: txnID, tableID: tableID}
	c := s.mu.private[key]
	if c == nil {
		if rs := s.mu.renameStates[key]; rs != nil && rs.private != nil {
			c = rs.private
		}
	}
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
	if txnOp == nil {
		return moerr.NewInvalidState(ctx, "retiring an auto-increment table requires a DDL transaction")
	}
	dc, err := newDeleteCtx(ctx, tableID)
	if err != nil {
		return err
	}
	s.checkpointStatement(tableID, txnOp, true)
	if journal, ok := s.store.(deleteJournal); ok {
		if err := journal.recordDelete(ctx, dc, txnOp); err != nil {
			return err
		}
	}
	txnMeta := txnOp.Txn()
	txnOp.AppendEventCallback(client.ClosedEvent, client.NewTxnEventCallback(s.txnClosed))
	s.mu.Lock()
	defer s.mu.Unlock()
	key := string(txnMeta.ID)
	s.mu.deletes[key] = append(s.mu.deletes[key], dc)
	if s.logger.Enabled(zap.InfoLevel) {
		s.logger.Info("ready to delete auto increment table cache",
			zap.Uint64("table-id", tableID),
			zap.String("txn", hex.EncodeToString(txnMeta.ID)))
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
	if txnOp != nil {
		txnID := string(txnOp.Txn().ID)
		if err := s.waitForCreator(ctx, tableID, txnID); err != nil {
			return timestamp.Timestamp{}, err
		}
		key := privateResetKey{txnID: txnID, tableID: tableID}
		s.mu.Lock()
		if !s.mu.closed && s.mu.private[key] == nil {
			if rs := s.mu.renameStates[key]; rs != nil && rs.private == nil {
				resolved, visible := resolveColumnNameForTxn(rs.ops, colName)
				if !visible {
					s.mu.Unlock()
					return timestamp.Timestamp{}, moerr.NewInternalErrorf(ctx, "missing auto-increment column cache %q", colName)
				}
				if c, ok := s.mu.tables[tableID]; ok && c.epoch() == autoIncrEpoch {
					tc, isTable := c.(*tableCache)
					if !isTable || tc.reserved >= len(tc.cols) {
						c.acquire()
						s.mu.Unlock()
						defer c.release()
						return c.getLastAllocateTS(ctx, resolved)
					}
				}
			}
		}
		s.mu.Unlock()
	}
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
	// A warm insert can also be waiting for a refill, private build or
	// commit visibility. Tie these waits to shutdown as well as the caller.
	insertCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := context.AfterFunc(s.buildCtx, func() {
		cancel(moerr.NewTxnNeedRetryWithDefChanged(ctx))
	})
	defer stop()
	ids, err := ts.insertAutoValues(insertCtx, tableID, vecs, rows, estimate)
	if err != nil && s.buildCtx.Err() != nil && ctx.Err() == nil {
		return GeneratedIDs{}, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return ids, err
}

type autoIncrementEpochKey struct{}

// Epochless callers need the generation observed with the offset rows.
type readAllocatorEpochKey struct{}
type autoIncrementEpoch struct {
	epoch      uint32
	txnID      string
	renameFrom *uint32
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

// WithAutoIncrementRenameEpoch supplies the lock-held predecessor as well as
// the successor epoch. Only a cache owned by that predecessor can transfer
// an unissued suffix across a committed rename.
func WithAutoIncrementRenameEpoch(ctx context.Context, from, to uint32, op client.TxnOperator) context.Context {
	ctx = WithAutoIncrementEpoch(ctx, to, op)
	view := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch)
	view.renameFrom = &from
	return context.WithValue(ctx, autoIncrementEpochKey{}, view)
}

func (s *service) CurrentValue(ctx context.Context, tableID uint64, col string) (uint64, error) {
	return s.currentValue(ctx, tableID, col, -1)
}

func (s *service) CurrentValueByIndex(ctx context.Context, tableID uint64, colIndex int) (uint64, error) {
	return s.currentValue(ctx, tableID, "", colIndex)
}

func (s *service) currentValue(ctx context.Context, tableID uint64, col string, index int) (uint64, error) {
	view, known := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch)
	if !known {
		cache, err := s.acquireEpochlessCache(ctx, tableID)
		if err == nil {
			defer cache.release()
			return s.currentCacheValue(ctx, tableID, cache, col, index, true)
		}
		if !errors.Is(err, errColdBuildAbandoned) {
			return 0, err
		}
		// Only metadata remains after the allocation callers have left.
		// Rejoin via the read-only path without starting a new reservation.
	}
	if err := s.waitForCreator(ctx, tableID, view.txnID); err != nil {
		return 0, err
	}
retry:
	var cols []AutoColumn
	lookupCol := col
	resolveLookupColLocked := func() bool {
		lookupCol = col
		if view.txnID == "" || index >= 0 {
			return true
		}
		rkey := privateResetKey{txnID: view.txnID, tableID: tableID}
		if s.mu.private[rkey] != nil {
			return true
		}
		if rs := s.mu.renameStates[rkey]; rs != nil && rs.private == nil {
			resolved, visible := resolveColumnNameForTxn(rs.ops, col)
			if !visible {
				return false
			}
			lookupCol = resolved
		}
		return true
	}

	s.mu.Lock()
	if !resolveLookupColLocked() {
		s.mu.Unlock()
		return 0, nil
	}
	key := cacheBuildKey{tableID: tableID, generation: s.mu.generation[tableID], epoch: view.epoch}
	cache, build, err := s.lookupCurrentLocked(ctx, key, view.txnID, known, index >= 0)
	if cache == nil && build == nil && err == nil {
		if legacy := s.mu.committedBuilds[tableID]; legacy != nil && (!known || legacy.epoch == view.epoch) {
			s.mu.Unlock()
			select {
			case <-legacy.ready:
				goto retry
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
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
			if !resolveLookupColLocked() {
				s.finishGenerationBuildLocked(tableID)
				s.builders.Done()
				s.mu.Unlock()
				return 0, nil
			}
			cache, build, err = s.lookupCurrentLocked(ctx, key, view.txnID, known, index >= 0)
		}
		s.finishGenerationBuildLocked(tableID)
		s.builders.Done()
	}
	if cache != nil {
		cache.acquire()
	}
	if build != nil {
		build.waiters++
	}
	s.mu.Unlock()
	if err != nil {
		return 0, err
	}
	if build != nil {
		cache, err = s.waitForAdmittedBuild(ctx, tableID, build, false)
		if errors.Is(err, errColdBuildAbandoned) && ctx.Err() == nil {
			goto retry
		}
		if err != nil {
			return 0, err
		}
	}
	if cache != nil {
		defer cache.release()
		return s.currentCacheValue(ctx, tableID, cache, lookupCol, index, !known)
	}
	if len(cols) == 0 {
		return 0, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}
	for _, item := range cols {
		if index >= 0 && item.ColIndex == index || index < 0 && sameColumnName(item.sqlName(), lookupCol) {
			return nextDemandValue(item), nil
		}
	}
	return 0, nil
}

// Resolve the current SQL name on epochless callers and use the durable offset
// for a demand column. Known-epoch callers can also reference private reset state.
func (s *service) currentCacheValue(ctx context.Context, id uint64, cache incrTableCache, name string, index int, epochless bool) (uint64, error) {
	if lazy, ok := cache.(*lazyPrivateTableCache); ok {
		built := lazy.acquireBuiltCache()
		if built != nil {
			defer built.release()
			return s.currentCacheValue(ctx, id, built, name, index, epochless)
		}
		cols, err := lazy.metadataColumns(ctx)
		if err != nil {
			return 0, err
		}
		for _, col := range cols {
			if index >= 0 && col.ColIndex == index || index < 0 && sameColumnName(col.sqlName(), name) {
				if col.onDemand {
					return nextDemandValue(col), nil
				}
				return nextColumnValue(cols, col.ColName), nil
			}
		}
		return 0, nil
	}
	cols := cache.columns()
	if epochless {
		var err error
		cols, err = s.currentColumns(ctx, id, cache)
		if err != nil {
			return 0, err
		}
	}
	for _, col := range cols {
		if !(index >= 0 && col.ColIndex == index || index < 0 && sameColumnName(col.sqlName(), name)) {
			continue
		}
		if col.onDemand {
			if epochless {
				return nextDemandValue(col), nil
			}
			live, err := s.currentColumns(ctx, id, cache)
			if err != nil {
				return 0, err
			}
			for _, item := range live {
				if item.ColIndex == col.ColIndex {
					return nextDemandValue(item), nil
				}
			}
			return 0, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		// A warm peer may still hold the original allocator key for this ordinal.
		for _, cached := range cache.columns() {
			if cached.ColIndex == col.ColIndex {
				return cache.currentValue(ctx, id, cached.ColName)
			}
		}
	}
	return 0, nil
}

func (s *service) currentColumns(ctx context.Context, tableID uint64, ts incrTableCache) ([]AutoColumn, error) {
	var ownerTxn client.TxnOperator
	if table, ok := ts.(*tableCache); ok {
		ownerTxn = table.getTxn()
	}
	if ownerTxn != nil {
		return s.store.GetColumns(ctx, tableID, ownerTxn)
	}
	readCtx, cancel := context.WithTimeoutCause(ctx, defaultAllocateTimeout, nil)
	defer cancel()
	return s.store.GetColumns(readCtx, tableID, nil)
}

func nextDemandValue(col AutoColumn) uint64 {
	// SHOW must not reserve values merely to display the next value.
	if col.Offset <= math.MaxUint64-col.Step {
		return col.Offset + col.Step
	}
	return 0
}

// Metadata may join an existing reservation but must never start one.
func (s *service) lookupCurrentLocked(ctx context.Context, key cacheBuildKey, txnID string, known, ordinal bool) (incrTableCache, *tableCacheBuild, error) {
	id := key.tableID
	if s.mu.closed || s.mu.generation[id] != key.generation {
		return nil, nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	owner, creating := s.mu.creators[id]
	if _, deleted := s.mu.destroyed[id]; deleted || (creating && owner != txnID) {
		return nil, nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", id))
	}
	rkey := privateResetKey{txnID: txnID, tableID: id}
	if private := s.mu.private[rkey]; private != nil {
		return private, nil, nil
	}
	if rs := s.mu.renameStates[rkey]; rs != nil && rs.private != nil {
		return rs.private, nil, nil
	}
	cache := s.mu.tables[id]
	if !known {
		if cache == nil {
			var pending *tableCacheBuild
			var epoch uint32
			for k, build := range s.mu.coldBuilds {
				if k.tableID == id && k.generation == key.generation && (pending == nil || k.epoch > epoch) {
					pending, epoch = build, k.epoch
				}
			}
			return nil, pending, nil
		}
		return cache, nil, nil
	}
	if key.epoch < s.mu.generationBuilds[id].minEpoch {
		return nil, nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if cache != nil && cache.epoch() != key.epoch {
		if tc, ok := cache.(*tableCache); ordinal && ok && key.epoch >= tc.metadataEpochFloor && key.epoch < tc.epoch() {
			return cache, nil, nil
		}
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
		if sameColumnName(col.ColName, name) {
			if col.Offset == ^uint64(0) {
				return 0
			}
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
	// Builder generations are recycled when builds drain. Keep a separate
	// reload counter for live creators so statement undo cannot resurrect
	// their invalidated cache, even if a later mutation builds a replacement.
	if _, creating := s.mu.creators[tableID]; creating {
		s.mu.creatorReloads[tableID]++
	}
	c := s.mu.tables[tableID]
	delete(s.mu.tables, tableID)
	s.mu.Unlock()
	if c != nil {
		c.retire()
	}
	return nil
}

func (s *service) SetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	return s.SetOffsets(ctx, tableID, []AutoColumnOffset{{ColName: colName, Offset: offset}}, txnOp)
}

// RenameColumn updates the durable allocator row by its logical column slot.
// Shared resident caches remain immutable while txnOp is uncommitted: renames
// are staged in transaction-private state so concurrent snapshot readers never
// observe uncommitted column names or race on tableCache.cols / columnCache.col,
// and committed renames atomically swap in a newly constructed immutable
// tableCache (or evict to reload). Rollback simply drops the staged state.
func (s *service) RenameColumn(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	txnOp client.TxnOperator) error {
	oldName = sqlcompat.ToLower(oldName)
	newName = sqlcompat.ToLower(newName)
	view, hasEpoch := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch)
	if oldName == newName && !hasEpoch {
		return nil
	}
	renamer, ok := s.store.(autoColumnRenamer)
	if !ok {
		return moerr.NewNotSupported(ctx, "auto-increment store cannot reconcile column rename")
	}
	s.checkpointStatement(tableID, txnOp, false)
	if err := renamer.RenameColumn(ctx, tableID, oldName, newName, colIndex, txnOp); err != nil {
		return err
	}
	op := renameColumnOp{oldName: oldName, newName: newName, colIndex: colIndex}
	if hasEpoch {
		op.epoch = &view.epoch
	}
	if txnOp == nil {
		s.mu.Lock()
		if s.mu.closed {
			s.mu.Unlock()
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		old := s.applyCommittedRenamesLocked(tableID, []renameColumnOp{op})
		s.mu.Unlock()
		if old != nil {
			old.retire()
		}
		return nil
	}

	txnID := string(txnOp.Txn().ID)
	key := privateResetKey{txnID: txnID, tableID: tableID}
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	// A table created inside txnOp is invisible to other transactions and owned
	// solely by txnID until handleCreatesLocked commits or retires it.
	if s.ownsCreateLocked(txnID, tableID) {
		return s.renameCreatorCacheLocked(ctx, tableID, txnID, txnOp, op)
	}
	state := s.mu.renameStates[key]
	owner := state == nil
	if owner {
		s.startGenerationBuildLocked(tableID)
		baseCache := s.mu.tables[tableID]
		state = &privateRenameState{
			ready:        make(chan struct{}),
			generation:   s.mu.generation[tableID],
			baseMinEpoch: s.mu.generationBuilds[tableID].minEpoch,
			baseCache:    baseCache,
		}
		if view, ok := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch); ok {
			state.epoch = view.epoch
			state.hasEpoch = true
			state.transferFromEpoch = view.renameFrom != nil && baseCache != nil && baseCache.epoch() == *view.renameFrom
		}
		s.mu.renameStates[key] = state
	}
	s.mu.Unlock()

	if owner {
		if err := s.appendRenameColumnCallback(txnOp, renameColumnCallback{
			key:   key,
			state: state,
		}); err != nil {
			s.mu.Lock()
			if s.mu.renameStates[key] == state {
				delete(s.mu.renameStates, key)
				s.finishGenerationBuildLocked(tableID)
			}
			s.mu.Unlock()
			close(state.ready)
			return err
		}
	} else {
		<-state.ready
	}

	var retired []incrTableCache
	s.mu.Lock()
	if s.mu.closed || s.mu.renameStates[key] != state {
		s.mu.Unlock()
		if owner {
			close(state.ready)
		}
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if view, ok := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch); ok {
		if state.transferFromEpoch && len(state.ops) > 0 && (view.renameFrom == nil || *view.renameFrom != state.epoch) {
			state.transferFromEpoch = false
		}
		if !state.hasEpoch || view.epoch > state.epoch {
			state.epoch = view.epoch
			state.hasEpoch = true
		}
	}
	state.ops = append(state.ops, op)
	if private := s.mu.private[key]; private != nil {
		if old := s.renamePrivateCacheLocked(key, private, op); old != nil {
			retired = append(retired, old)
		}
	}
	if state.private != nil {
		if tc, ok := state.private.(*tableCache); ok {
			cloned, keep := tc.cloneWithRenames([]renameColumnOp{op})
			if !keep {
				state.private = nil
				if cloned != nil {
					state.private = cloned
				} else {
					state.transferFromEpoch = false
					state.baseSuperseded = true
				}
				retired = append(retired, tc)
			}
		}
	}
	s.mu.Unlock()
	if owner {
		close(state.ready)
	}
	for _, old := range retired {
		old.retire()
	}
	return nil
}

func (s *service) appendRenameColumnCallback(
	txnOp client.TxnOperator,
	callback renameColumnCallback,
) (err error) {
	defer func() {
		if recover() != nil {
			err = moerr.NewTxnNeedRetryWithDefChanged(context.Background())
		}
	}()
	txnOp.AppendEventCallback(
		client.ClosedEvent,
		client.NewTxnEventCallbackWithValue(s.renameColumnClosed, callback),
	)
	return nil
}

func (s *service) renameColumnClosed(
	_ context.Context,
	_ client.TxnOperator,
	event client.TxnEvent,
	v any,
) error {
	callback := v.(renameColumnCallback)
	<-callback.state.ready
	var retired []incrTableCache
	s.mu.Lock()
	if s.mu.renameStates[callback.key] != callback.state {
		s.mu.Unlock()
		return nil
	}
	id := callback.key.tableID
	state := callback.state
	delete(s.mu.renameStates, callback.key)
	private := state.private
	state.private = nil
	if event.Txn.Status == txn.TxnStatus_Committed && !s.mu.closed && s.mu.private[callback.key] == nil {
		old := s.mu.tables[id]
		_, dropped := s.mu.destroyed[id]
		minEpoch := s.mu.generationBuilds[id].minEpoch
		stateEpoch, hasEpoch := state.epoch, state.hasEpoch
		if private != nil {
			stateEpoch, hasEpoch = private.epoch(), true
		}
		genMismatch := s.mu.generation[id] != state.generation
		minEpochRaised := minEpoch > state.baseMinEpoch
		var epochStale, newerOld bool
		if hasEpoch {
			epochStale = stateEpoch < minEpoch
			newerOld = old != nil && old.epoch() > stateEpoch
		} else {
			epochStale = minEpochRaised
		}
		stale := genMismatch || epochStale || newerOld
		evictOld := old != nil && !newerOld &&
			(cacheMatchesPreRename(old, state.ops) || (hasEpoch && old.epoch() < stateEpoch))

		if stale {
			// Unlock precedes ClosedEvent, so a successor reset or rename can
			// already own s.mu.tables[id]. Never install private, never mutate
			// the live cache, and never evict a strictly newer epoch; only evict
			// an older/same-epoch cache that still carries pre-rename columns.
			// When stale is triggered only by a same-epoch generation change,
			// bump generation again to fence in-flight pre-commit cold builds
			// started under the intermediate generation.
			if !dropped && !epochStale && !newerOld {
				s.bumpGenerationLocked(id)
			}
			if evictOld {
				delete(s.mu.tables, id)
				retired = append(retired, old)
			}
		} else if !dropped {
			if private != nil {
				s.bumpGenerationLocked(id)
				if old == state.baseCache {
					if old != nil {
						delete(s.mu.tables, id)
						retired = append(retired, old)
					}
					private.commit()
					s.mu.tables[id] = private
					private = nil
				} else if evictOld {
					delete(s.mu.tables, id)
					retired = append(retired, old)
				}
			} else if !state.baseSuperseded && old == state.baseCache && (old == nil || !hasEpoch || old.epoch() == stateEpoch || state.transferFromEpoch) {
				if state.transferFromEpoch && old != nil && old.epoch() != stateEpoch {
					s.bumpGenerationLocked(id)
					if tc, ok := old.(*tableCache); ok {
						replacement, _ := tc.cloneWithRenames(state.ops)
						if replacement != nil {
							s.mu.tables[id] = replacement
						} else {
							delete(s.mu.tables, id)
						}
					} else {
						delete(s.mu.tables, id)
					}
					retired = append(retired, old)
				} else if evicted := s.applyCommittedRenamesLocked(id, state.ops); evicted != nil {
					retired = append(retired, evicted)
				}
			} else {
				s.bumpGenerationLocked(id)
				if evictOld {
					delete(s.mu.tables, id)
					retired = append(retired, old)
				}
			}
		}
	}
	s.finishGenerationBuildLocked(id)
	s.mu.Unlock()
	if private != nil {
		private.retire()
	}
	for _, old := range retired {
		old.retire()
	}
	return nil
}

// cacheMatchesPreRename reports whether cache still carries pre-rename column
// names from ops rather than already-applied post-rename or unrelated successor
// column names. Non-*tableCache implementations are conservatively treated as
// matching so they fall back to cold reload.
func cacheMatchesPreRename(cache incrTableCache, ops []renameColumnOp) bool {
	if len(ops) == 0 {
		return false
	}
	tc, ok := cache.(*tableCache)
	if !ok {
		return true
	}
	_, alreadyApplied, matched := tc.applyRenamesToCols(ops)
	return !alreadyApplied && matched
}

func (s *service) renamePrivateCacheLocked(
	key privateResetKey,
	private incrTableCache,
	op renameColumnOp,
) incrTableCache {
	if lpc, ok := private.(*lazyPrivateTableCache); ok {
		old, replaced := lpc.renameColumn(op)
		if reg := s.mu.privateCallbacks[key]; reg != nil {
			if op.epoch != nil {
				reg.resetEpoch = *op.epoch
			}
			if replaced && reg.promotion != nil {
				s.finishBuildLocked(*reg.promotion)
				reg.promotion = nil
			}
			if built := builtPrivateResetCache(private); built != nil && built.epoch() != 0 && reg.promotion == nil {
				s.registerPromotionLocked(key, private, built)
			}
		}
		return old
	}
	if tc, ok := private.(*tableCache); ok {
		cloned, keep := tc.cloneWithRenames([]renameColumnOp{op})
		if keep {
			return nil
		}
		if cloned != nil {
			s.mu.private[key] = cloned
		} else {
			s.removePrivateLocked(key)
		}
		return tc
	}
	return nil
}

// A creator cannot use the committed-store rebuild path. If a range cannot
// transfer, rebuild from its own transaction and fence concurrent publication.
func (s *service) renameCreatorCacheLocked(ctx context.Context, id uint64, owner string, txnOp client.TxnOperator, op renameColumnOp) error {
	cur := s.mu.tables[id]
	if tc, ok := cur.(*tableCache); ok {
		cloned, keep := tc.cloneWithRenames([]renameColumnOp{op})
		if keep {
			s.mu.Unlock()
			return nil
		}
		if cloned != nil {
			s.bumpGenerationLocked(id)
			s.mu.tables[id] = cloned
			s.mu.Unlock()
			cur.retire()
			return nil
		}
	}
	epoch := uint32(0)
	if cur != nil {
		epoch = cur.epoch()
	}
	if op.epoch != nil {
		epoch = *op.epoch
	}
	s.startGenerationBuildLocked(id)
	generation := s.bumpGenerationLocked(id)
	s.builders.Add(1)
	s.mu.Unlock()
	defer s.builders.Done()
	defer s.finishGenerationBuild(id)

	buildCtx, cancel := context.WithTimeoutCause(ctx, defaultAllocateTimeout, moerr.CauseDoAllocate)
	defer cancel()
	stop := context.AfterFunc(s.buildCtx, cancel)
	defer stop()
	cols, err := s.store.GetColumns(buildCtx, id, txnOp)
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		return moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", id))
	}
	// The allocator row has been renamed. The engine catalog request can
	// still be pending within this ALTER statement.
	for i := range cols {
		if cols[i].ColIndex == op.colIndex {
			op.apply(&cols[i])
		}
	}
	replacement, err := newTableCache(buildCtx, s.sid, id, epoch, cols, s.cfg, s.allocator, txnOp, false)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.mu.closed || !s.ownsCreateLocked(owner, id) || s.mu.generation[id] != generation || s.mu.tables[id] != cur {
		s.mu.Unlock()
		replacement.retire()
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	s.mu.tables[id] = replacement
	s.mu.Unlock()
	if cur != nil {
		cur.retire()
	}
	return nil
}

func (s *service) applyCommittedRenamesLocked(tableID uint64, ops []renameColumnOp) incrTableCache {
	if len(ops) == 0 {
		return nil
	}
	s.bumpGenerationLocked(tableID)
	cur := s.mu.tables[tableID]
	if cur == nil {
		return nil
	}
	tc, ok := cur.(*tableCache)
	if !ok {
		delete(s.mu.tables, tableID)
		return cur
	}
	cloned, keep := tc.cloneWithRenames(ops)
	if keep {
		return nil
	}
	if cloned != nil {
		s.mu.tables[tableID] = cloned
		return tc
	}
	delete(s.mu.tables, tableID)
	return tc
}

// resolveColumnNameForTxn maps a post-rename column name queried inside a
// transaction with staged uncommitted renames back to the column's name in the
// immutable pre-commit resident cache. Returns ok=false if targetName was
// renamed away and not subsequently replaced by a later rename.
func resolveColumnNameForTxn(ops []renameColumnOp, targetName string) (string, bool) {
	cur := sqlcompat.ToLower(targetName)
	for i := len(ops) - 1; i >= 0; i-- {
		if sameColumnName(ops[i].newName, cur) {
			cur = ops[i].oldName
		} else if sameColumnName(ops[i].oldName, cur) {
			return "", false
		}
	}
	return cur, true
}

// SetOffsets applies every column floor in one transaction and builds one
// replacement cache. This keeps per-column state independent during validation
// and prevents a second reset from consuming the first column's new block.
func (s *service) SetOffsets(
	ctx context.Context,
	tableID uint64,
	offsets []AutoColumnOffset,
	txnOp client.TxnOperator,
) error {
	if len(offsets) == 0 {
		return nil
	}
	normalizedOffsets := make([]AutoColumnOffset, len(offsets))
	for i, update := range offsets {
		normalizedOffsets[i] = update
		normalizedOffsets[i].ColName = sqlcompat.ToLower(update.ColName)
	}
	offsets = normalizedOffsets
	if txnOp != nil && !client.RequireAutoIncrEpochFenceCommit(txnOp) {
		return moerr.NewNotSupported(ctx, "transaction operator cannot enforce AUTO_INCREMENT epochs")
	}
	s.checkpointStatement(tableID, txnOp, false)
	var (
		txnKey           string
		ownedCreate      bool
		createCache      incrTableCache
		createEpoch      uint32
		createGeneration uint64
		createResetKey   privateResetKey
		staleCreateCache incrTableCache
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
			createCache = s.mu.tables[tableID]
			if createCache != nil {
				createEpoch = createCache.epoch()
				if view, ok := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch); ok {
					createEpoch = view.epoch
				}
			}
		}
	}
	s.mu.Unlock()
	defer s.builders.Done()
	if ownedCreate {
		if createCache == nil {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	}

	// Validate every target and retain the pre-reset values before the first
	// mutation. This makes a handled later-column failure safe even if the
	// caller subsequently commits the transaction.
	cols, err := s.store.GetColumns(ctx, tableID, txnOp)
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		return moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}
	originals := make([]AutoColumnOffset, len(offsets))
	for i, update := range offsets {
		if err := validateResetTarget(ctx, tableID, cols, update.ColName); err != nil {
			return err
		}
		for _, col := range cols {
			if sameColumnName(col.sqlName(), update.ColName) {
				originals[i] = AutoColumnOffset{ColName: col.sqlName(), Offset: col.Offset}
				break
			}
		}
	}
	applied := 0
	rollbackOffsets := func() {
		for i := applied - 1; i >= 0; i-- {
			_ = s.allocator.forceSetOffset(context.WithoutCancel(ctx), tableID, originals[i].ColName, originals[i].Offset, txnOp)
		}
	}

	// ALTER TABLE AUTO_INCREMENT explicitly resets the next value. The caller
	// has already checked table data and holds the DDL lock, so bypass the
	// store-level monotonic guard that protects normal pre-allocation updates.
	for _, update := range offsets {
		if err := s.allocator.forceSetOffset(ctx, tableID, update.ColName, update.Offset, txnOp); err != nil {
			rollbackOffsets()
			return err
		}
		applied++
	}
	if txnOp == nil {
		if err := s.Reload(ctx, tableID); err != nil {
			rollbackOffsets()
			return err
		}
		return nil
	}

	readback, err := s.store.GetColumns(ctx, tableID, txnOp)
	if err != nil {
		rollbackOffsets()
		return err
	}
	for _, update := range offsets {
		if err := verifyResetOffset(ctx, tableID, readback, update.ColName, update.Offset); err != nil {
			rollbackOffsets()
			return err
		}
	}

	if ownedCreate {
		s.mu.Lock()
		delete(s.mu.createdResets, createResetKey)
		s.startGenerationBuildLocked(tableID)
		createGeneration = s.bumpGenerationLocked(tableID)
		s.mu.Unlock()
		defer s.finishGenerationBuild(tableID)
		if staleCreateCache != nil {
			staleCreateCache.retire()
		}
		// CREATE TABLE (including clone/copy ALTER) is tracked by
		// handleCreatesLocked. Publish the post-reset cache through that path so
		// the committed table cannot retain its pre-reset range.
		replacement, err := newTableCache(
			ctx,
			s.sid,
			tableID,
			createEpoch,
			readback,
			s.cfg,
			s.allocator,
			txnOp,
			false,
		)
		if err != nil {
			rollbackOffsets()
			return err
		}

		s.mu.Lock()
		if s.mu.closed ||
			!s.ownsCreateLocked(txnKey, tableID) ||
			s.mu.generation[tableID] != createGeneration ||
			s.mu.tables[tableID] != createCache {
			s.mu.Unlock()
			replacement.retire()
			rollbackOffsets()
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
	for i := range readback {
		readback[i].epoch = view.epoch
	}
	private := newLazyPrivateTableCache(
		tableID,
		readback,
		func(buildCtx context.Context, buildCols []AutoColumn) (incrTableCache, error) {
			return s.buildPrivateTableCache(
				buildCtx,
				func() (incrTableCache, error) {
					return newTableCache(
						buildCtx, s.sid, tableID, buildCols[0].epoch, buildCols, s.cfg, s.allocator, txnOp, false)
				})
		})
	lazy := private.(*lazyPrivateTableCache)
	lazy.shutdown = s.buildCtx.Done()
	lazy.readback = func(readCtx context.Context) ([]AutoColumn, error) {
		s.mu.Lock()
		if s.mu.closed {
			s.mu.Unlock()
			return nil, moerr.NewTxnNeedRetryWithDefChanged(readCtx)
		}
		s.builders.Add(1)
		s.mu.Unlock()
		defer s.builders.Done()
		ctx, cancel := context.WithTimeoutCause(readCtx, defaultAllocateTimeout, moerr.CauseDoAllocate)
		defer cancel()
		stop := context.AfterFunc(s.buildCtx, cancel)
		defer stop()
		return s.store.GetColumns(ctx, tableID, txnOp)
	}
	lazy.publish = func(cache *lazyPrivateTableCache) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if built := builtPrivateResetCache(cache); built != nil && built.epoch() != 0 {
			s.registerPromotionLocked(key, cache, built)
		}
	}
	if err := s.installPrivateReset(ctx, tableID, txnOp, private); err != nil {
		rollbackOffsets()
		return err
	}
	return nil
}

func validateResetTarget(ctx context.Context, tableID uint64, cols []AutoColumn, name string) error {
	name = sqlcompat.ToLower(name)
	matched := 0
	for _, col := range cols {
		if sameColumnName(col.sqlName(), name) {
			matched++
		}
	}
	if matched != 1 {
		return moerr.NewInternalErrorf(ctx, "missing or duplicate AUTO_INCREMENT column %q for table %d", name, tableID)
	}
	return nil
}

// A zero-row UPDATE may mean either an unchanged offset or a missing
// allocator row (for example after a rename). Verify the in-transaction
// readback before publishing a cache or advancing the catalog generation.
func verifyResetOffset(ctx context.Context, tableID uint64, cols []AutoColumn, name string, offset uint64) error {
	name = sqlcompat.ToLower(name)
	matched := false
	for _, col := range cols {
		if !sameColumnName(col.sqlName(), name) {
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

func (s *service) invalidateCommittedBuildLocked(tableID uint64) {
	if build := s.mu.committedBuilds[tableID]; build != nil {
		delete(s.mu.committedBuilds, tableID)
		close(build.ready)
	}
}

func (s *service) bumpGenerationLocked(tableID uint64) uint64 {
	s.invalidateCommittedBuildLocked(tableID)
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
func (s *service) registerPromotionLocked(owner privateResetKey, private, cache incrTableCache) {
	if s.mu.closed || s.mu.private[owner] != private || cache == nil {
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

// builtPrivateResetCache returns an already materialized cache without starting
// a build or waiting. The service lock may be held: lazyPrivateTableCache never
// acquires service.mu while holding its own mutex.
func builtPrivateResetCache(private incrTableCache) incrTableCache {
	lazy, ok := private.(*lazyPrivateTableCache)
	if !ok {
		return nil
	}
	lazy.mu.Lock()
	defer lazy.mu.Unlock()
	return lazy.mu.cache
}

// takeSupersededPrivateLocked transfers ownership of all non-current reset
// generations to the caller. The caller retires them after releasing service.mu.
func (s *service) takeSupersededPrivateLocked(key privateResetKey) []incrTableCache {
	registration := s.mu.privateCallbacks[key]
	if registration == nil || len(registration.previous) == 0 {
		return nil
	}
	retired := make([]incrTableCache, 0, len(registration.previous))
	for _, generation := range registration.previous {
		retired = append(retired, generation.cache)
	}
	registration.previous = nil
	return retired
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
	if registration != nil && s.mu.privateCallbacks[key] == registration && len(registration.previous) > 0 {
		last := len(registration.previous) - 1
		restore := registration.previous[last]
		registration.previous = registration.previous[:last]
		registration.resetEpoch = restore.resetEpoch
		s.mu.private[key] = restore.cache
		// A materialized reset publishes its reserved suffix just as it did
		// before the failed replacement superseded it.
		if built := builtPrivateResetCache(restore.cache); built != nil && restore.resetEpoch != 0 {
			s.registerPromotionLocked(key, restore.cache, built)
		}
	}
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

// CommitOffsetReset ends statement-level restore history after a successful
// ALTER. The current generation remains transaction-private until ClosedEvent.
func (s *service) CommitOffsetReset(
	_ context.Context,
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
	var superseded []incrTableCache
	if s.mu.privateCallbacks[key] == registration {
		superseded = s.takeSupersededPrivateLocked(key)
	}
	s.mu.Unlock()
	for _, cache := range superseded {
		cache.retire()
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
	// Promotion builds have no worker. Withdraw their registrations before
	// draining admitted inserts, which can be waiting on a ClosedEvent that
	// will only run after shutdown. Worker-backed builds retain their sole
	// completion owner and observe buildCtx cancellation.
	for _, reg := range s.mu.privateCallbacks {
		if reg.promotion != nil {
			s.finishBuildLocked(*reg.promotion)
			reg.promotion = nil
		}
	}
	for id, build := range s.mu.committedBuilds {
		if build.cancel != nil {
			build.cancel()
		}
		s.invalidateCommittedBuildLocked(id)
	}
	s.mu.Unlock()

	s.buildCancel()
	s.stopper.Stop()
	s.inserts.Wait()
	s.builders.Wait()

	s.mu.Lock()
	tables := make([]incrTableCache, 0, len(s.mu.tables)+len(s.mu.private)+len(s.mu.createdResets))
	for _, tc := range s.mu.tables {
		tables = append(tables, tc)
	}
	for key := range s.mu.private {
		tables = append(tables, s.removePrivateLocked(key))
		tables = append(tables, s.takeSupersededPrivateLocked(key)...)
	}
	for _, tc := range s.mu.createdResets {
		tables = append(tables, tc)
	}
	for _, rs := range s.mu.renameStates {
		if rs.private != nil {
			tables = append(tables, rs.private)
			rs.private = nil
		}
	}
	s.mu.private = make(map[privateResetKey]incrTableCache)
	s.mu.privateCallbacks = make(map[privateResetKey]*privateResetRegistration)
	s.mu.createdResets = make(map[privateResetKey]incrTableCache)
	s.mu.renameStates = make(map[privateResetKey]*privateRenameState)
	for _, ready := range s.mu.creatorReady {
		close(ready)
	}
	s.mu.creatorReady = make(map[uint64]chan struct{})
	s.mu.creatorReloads = make(map[uint64]uint64)
	s.mu.generation = make(map[uint64]uint64)
	s.mu.generationBuilds = make(map[uint64]generationBuilds)
	s.mu.Unlock()
	for _, tc := range tables {
		if tc != nil {
			tc.retire()
		}
	}

	s.allocator.close()

	// Give work skipped for in-flight allocations one final pass after drain.
	// Dependencies may already be stopping. Committed retirements survive
	// shutdown, so bound the whole pass rather than waiting a full SQL timeout.
	ctx, cancel := context.WithTimeoutCause(context.Background(), time.Second, moerr.CauseDestroyTables)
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
	if old != nil {
		if registration.promotion != nil {
			s.finishBuildLocked(*registration.promotion)
			registration.promotion = nil
		}
		registration.previous = append(registration.previous, privateResetGeneration{
			cache:      old,
			resetEpoch: registration.resetEpoch,
		})
		delete(s.mu.private, key)
	}
	var oldRenamePrivate incrTableCache
	if rs := s.mu.renameStates[key]; rs != nil {
		if rs.private != nil {
			oldRenamePrivate = rs.private
			rs.private = nil
		}
		rs.transferFromEpoch = false
		rs.baseSuperseded = true
		rs.resetGen++
	}
	view, _ := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch)
	registration.resetEpoch = view.epoch
	s.mu.private[key] = private
	s.mu.Unlock()
	if owner {
		close(registration.ready)
	}
	if oldRenamePrivate != nil {
		oldRenamePrivate.retire()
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
	if private != nil && event.Txn.Status == txn.TxnStatus_Committed && !s.mu.closed {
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
	superseded := s.takeSupersededPrivateLocked(callback.key)
	delete(s.mu.privateCallbacks, callback.key)
	s.mu.Unlock()
	if private != nil {
		private.retire()
	}
	for _, cache := range superseded {
		cache.retire()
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

func (s *service) acquireEpochlessCache(ctx context.Context, tableID uint64) (incrTableCache, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.mu.Lock()
		if s.mu.closed {
			s.mu.Unlock()
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		if _, deleted := s.mu.destroyed[tableID]; deleted {
			s.mu.Unlock()
			return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
		}
		if cache := s.mu.tables[tableID]; cache != nil {
			cache.acquire()
			s.mu.Unlock()
			return cache, nil
		}
		var pending *tableCacheBuild
		var epoch uint32
		for key, build := range s.mu.coldBuilds {
			if key.tableID == tableID && key.generation == s.mu.generation[tableID] && (pending == nil || key.epoch > epoch) {
				pending, epoch = build, key.epoch
			}
		}
		if pending != nil {
			pending.waiters++
			s.mu.Unlock()
			cache, err := s.waitForAdmittedBuild(ctx, tableID, pending, false)
			if err != nil {
				return nil, err
			}
			return cache, nil
		}
		if build := s.mu.committedBuilds[tableID]; build != nil {
			s.mu.Unlock()
			select {
			case <-build.ready:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		readCtx, cancel := context.WithTimeoutCause(ctx, defaultAllocateTimeout, nil)
		build := &committedCacheBuild{ready: make(chan struct{}), cancel: cancel}
		s.mu.committedBuilds[tableID] = build
		generation := s.mu.generation[tableID]
		s.startGenerationBuildLocked(tableID)
		s.builders.Add(1)
		s.mu.Unlock()
		cache, err := s.buildEpochlessCache(ctx, readCtx, tableID, generation, build)
		if cache != nil || err != nil {
			return cache, err
		}
	}
}

func (s *service) buildEpochlessCache(ctx, readCtx context.Context, id, generation uint64, build *committedCacheBuild) (incrTableCache, error) {
	defer s.builders.Done()
	defer func() {
		s.mu.Lock()
		if s.mu.committedBuilds[id] == build {
			s.invalidateCommittedBuildLocked(id)
		}
		s.finishGenerationBuildLocked(id)
		s.mu.Unlock()
	}()
	cols, err := s.store.GetColumns(context.WithValue(readCtx, readAllocatorEpochKey{}, true), id, nil)
	build.cancel()
	s.mu.Lock()
	if s.mu.closed || s.mu.generation[id] != generation {
		s.mu.Unlock()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if ctx.Err() != nil {
		s.mu.Unlock()
		return nil, ctx.Err()
	}
	if s.mu.committedBuilds[id] != build {
		s.mu.Unlock()
		return nil, nil
	}
	if err != nil {
		s.mu.Unlock()
		return nil, err
	}
	if len(cols) == 0 {
		s.mu.Unlock()
		return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", id))
	}
	epoch := cols[0].epoch
	build.epoch = epoch
	build.allocating = true
	s.mu.Unlock()
	replacement, err := newTableCache(ctx, s.sid, id, epoch, cols, s.cfg, s.allocator, nil, true)
	if replacement == nil {
		return nil, err
	}
	s.mu.Lock()
	if s.mu.closed || s.mu.generation[id] != generation || s.mu.committedBuilds[id] != build {
		s.mu.Unlock()
		replacement.retire()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	s.mu.tables[id] = replacement
	if err == nil {
		replacement.acquire()
	}
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return replacement, nil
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
	if err := s.waitForCreator(ctx, tableID, txnID); err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if txnOp != nil {
		// Check ownership under the same lock as cold admission. An ALTER
		// must never join its own pending publication.
		rkey := privateResetKey{txnID: txnID, tableID: tableID}
		// Caller-owned grants (including lazy materialization by a timestamp
		// lookup) are written in the caller's statement. Public allocations
		// are independently durable and need no statement checkpoint.
		if s.mu.private[rkey] != nil || s.mu.renameStates[rkey] != nil || s.ownsCreateLocked(txnID, tableID) {
			s.mu.Unlock()
			s.checkpointStatement(tableID, txnOp, false)
			s.mu.Lock()
			if s.mu.closed {
				s.mu.Unlock()
				return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
		}
		if private := s.mu.private[rkey]; private != nil {
			private.acquire()
			s.mu.Unlock()
			return private, nil
		}
		if rs := s.mu.renameStates[rkey]; rs != nil {
			return s.acquirePrivateRenameCacheLocked(ctx, tableID, autoIncrEpoch, txnOp, rkey, rs)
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
	c := s.mu.tables[tableID]
	var partial *tableCache
	if c != nil && c.epoch() == autoIncrEpoch {
		if tc, ok := c.(*tableCache); ok && tc.reserved < len(tc.cols) {
			partial = tc
		} else {
			c.acquire()
			s.mu.Unlock()
			return c, nil
		}
	}
	if c != nil && c.epoch() > autoIncrEpoch {
		s.mu.Unlock()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if _, ok := s.mu.destroyed[tableID]; ok {
		s.mu.Unlock()
		return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
	}
	if build := s.mu.committedBuilds[tableID]; build != nil {
		if autoIncrEpoch > build.epoch && !build.allocating {
			s.invalidateCommittedBuildLocked(tableID)
		} else {
			s.mu.Unlock()
			select {
			case <-build.ready:
				return s.acquireTableCacheForEpoch(ctx, tableID, autoIncrEpoch, txnOp)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	// Advancing the catalog epoch supersedes any older build before its publication.
	for key := range s.mu.coldBuilds {
		if key.tableID == tableID && key.generation == s.mu.generation[tableID] && key.epoch > autoIncrEpoch {
			s.mu.Unlock()
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	}
	// Lookup, admission and publication share s.mu, but no store I/O or
	// wait holds it. Only the leader may reserve a block for this key.
	key := cacheBuildKey{tableID: tableID, generation: s.mu.generation[tableID], epoch: autoIncrEpoch}
	if build := s.mu.coldBuilds[key]; build != nil {
		build.waiters++
		build.allocationWaiters++
		s.mu.Unlock()
		cache, err := s.waitForAdmittedBuild(ctx, tableID, build, true)
		if errors.Is(err, errColdBuildAbandoned) && ctx.Err() == nil {
			return s.acquireTableCacheForEpoch(ctx, tableID, autoIncrEpoch, txnOp)
		}
		return cache, err
	}
	readCtx, readCancel := context.WithCancel(context.WithoutCancel(ctx))
	build := &tableCacheBuild{ready: make(chan struct{}), readCancel: readCancel, waiters: 1, allocationWaiters: 1, allocating: partial != nil}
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
		defer readCancel()
		opCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		defer cancel()
		stop := context.AfterFunc(s.buildCtx, cancel)
		defer stop()
		stopRead := context.AfterFunc(s.buildCtx, readCancel)
		defer stopRead()

		if partial != nil {
			defer partial.release()
			build.cache, build.err = s.resumeTableCache(opCtx, key, partial)
		} else {
			build.cache, build.err = s.buildCommittedTableCache(opCtx, readCtx, key, build)
		}
		s.mu.Lock()
		if s.mu.closed {
			build.err = moerr.NewTxnNeedRetryWithDefChanged(opCtx)
		}
		s.finishBuildLocked(key)
		s.mu.Unlock()
	}()
	cache, err := s.waitForAdmittedBuild(ctx, tableID, build, true)
	if errors.Is(err, errColdBuildAbandoned) && ctx.Err() == nil {
		return s.acquireTableCacheForEpoch(ctx, tableID, autoIncrEpoch, txnOp)
	}
	return cache, err
}

func (s *service) waitForAdmittedBuild(ctx context.Context, tableID uint64, build *tableCacheBuild, allocate bool) (incrTableCache, error) {
	cache, err := s.waitForBuild(ctx, tableID, build)
	s.mu.Lock()
	build.waiters--
	if allocate {
		build.allocationWaiters--
	}
	if build.waiters == 0 && !build.allocating && build.readCancel != nil {
		build.readCancel()
	}
	s.mu.Unlock()
	return cache, err
}

// acquirePrivateRenameCacheLocked lazily builds a transaction-private cache
// inside txnOp when a transaction performs DML after an uncommitted RENAME
// COLUMN. Calling the store inside txnOp avoids self-deadlocking on the
// mo_increment_columns row lock held by txnOp and never mutates the shared
// resident cache before commit. Caller holds s.mu.Lock() on entry and must NOT
// unlock on return.
func (s *service) acquirePrivateRenameCacheLocked(
	ctx context.Context,
	tableID uint64,
	autoIncrEpoch uint32,
	txnOp client.TxnOperator,
	key privateResetKey,
	rs *privateRenameState,
) (incrTableCache, error) {
	if cache := rs.private; cache != nil {
		cache.acquire()
		s.mu.Unlock()
		return cache, nil
	}
	if rs.build != nil {
		build := rs.build
		resetGen := rs.resetGen
		s.mu.Unlock()
		if err := build.wait(ctx, s.buildCtx.Done()); err != nil {
			return nil, err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.mu.closed || s.mu.renameStates[key] != rs || s.mu.private[key] != nil || rs.resetGen != resetGen {
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return build.acquireLocked(ctx, rs.private)
	}
	build := &tableCacheBuild{ready: make(chan struct{})}
	rs.build = build
	opCount := len(rs.ops)
	resetGen := rs.resetGen
	s.mu.Unlock()

	cache, err := s.buildPrivateTableCache(ctx, func() (incrTableCache, error) {
		readCtx, cancel := context.WithTimeoutCause(ctx, defaultAllocateTimeout, moerr.CauseDoAllocate)
		stop := func() bool { return false }
		if s.buildCtx != nil {
			stop = context.AfterFunc(s.buildCtx, cancel)
		}
		cols, err := s.store.GetColumns(readCtx, tableID, txnOp)
		stop()
		readErr := moerr.AttachCause(readCtx, err)
		cancel()
		if ctx.Err() != nil {
			return nil, context.Cause(ctx)
		}
		if s.buildCtx != nil && s.buildCtx.Err() != nil {
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		if readErr != nil {
			return nil, readErr
		}
		if len(cols) == 0 {
			return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
		}
		s.mu.Lock()
		stillActive := !s.mu.closed && s.mu.renameStates[key] == rs && s.mu.private[key] == nil && rs.resetGen == resetGen
		s.mu.Unlock()
		if !stillActive {
			return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		return newTableCache(ctx, s.sid, tableID, autoIncrEpoch, cols, s.cfg, s.allocator, txnOp, false)
	})

	var obsolete incrTableCache
	s.mu.Lock()
	active := !s.mu.closed && s.mu.renameStates[key] == rs && s.mu.private[key] == nil && rs.resetGen == resetGen
	if err == nil && active && len(rs.ops) > opCount {
		if tc, ok := cache.(*tableCache); ok {
			cloned, keep := tc.cloneWithRenames(rs.ops[opCount:])
			if !keep {
				obsolete = cache
				if cloned != nil {
					cache = cloned
				} else {
					cache = nil
					err = moerr.NewTxnNeedRetryWithDefChanged(ctx)
				}
			}
		}
	}
	if err == nil && active {
		rs.private = cache
		rs.epoch = cache.epoch()
		rs.hasEpoch = true
		rs.transferFromEpoch = false
		rs.baseSuperseded = true
		build.cache = cache
		cache.acquire()
	} else if err != nil {
		build.err = err
	} else {
		build.err = moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if rs.build == build {
		rs.build = nil
	}
	close(build.ready)
	s.mu.Unlock()
	if obsolete != nil {
		obsolete.retire()
	}
	if err != nil {
		return nil, err
	}
	if !active {
		cache.retire()
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return cache, nil
}

// waitForCreator closes only after the creator's ClosedEvent has published or
// discarded its cache. Catalog locks are released before that callback, so
// readers must join this publication window instead of reporting a transient
// missing table.
func (s *service) waitForCreator(ctx context.Context, tableID uint64, txnID string) error {
	s.mu.Lock()
	if s.mu.closed {
		s.mu.Unlock()
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	owner, creating := s.mu.creators[tableID]
	ready := s.mu.creatorReady[tableID]
	if !creating || owner == txnID {
		s.mu.Unlock()
		return nil
	}
	s.builders.Add(1)
	s.mu.Unlock()
	// A brand-new table is intentionally invisible until its creator commits.
	// Only wait when the durable allocator row is already visible, which is the
	// short post-commit publication window this barrier closes.
	readCtx, cancel := context.WithTimeoutCause(ctx, defaultAllocateTimeout, moerr.CauseDoAllocate)
	stop := func() bool { return false }
	if s.buildCtx != nil {
		stop = context.AfterFunc(s.buildCtx, cancel)
	}
	cols, err := s.store.GetColumns(readCtx, tableID, nil)
	stop()
	readErr := moerr.AttachCause(readCtx, err)
	cancel()
	s.builders.Done()
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	if s.buildCtx != nil && s.buildCtx.Err() != nil {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	s.mu.Lock()
	closed := s.mu.closed
	s.mu.Unlock()
	if closed {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if readErr != nil {
		return readErr
	}
	if len(cols) == 0 {
		return nil
	}
	if ready == nil {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	var buildDone <-chan struct{}
	if s.buildCtx != nil {
		buildDone = s.buildCtx.Done()
	}
	select {
	case <-ready:
		s.mu.Lock()
		closed := s.mu.closed
		s.mu.Unlock()
		if closed {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-buildDone:
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
}

func (s *service) waitForBuild(ctx context.Context, tableID uint64, build *tableCacheBuild) (incrTableCache, error) {
	if err := build.wait(ctx, s.buildCtx.Done()); err != nil {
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

func (s *service) buildCommittedTableCache(ctx, readParent context.Context, key cacheBuildKey, build *tableCacheBuild) (incrTableCache, error) {
	// The independent SQL transaction requires a deadline, including on reads.
	readCtx, cancel := context.WithTimeoutCause(readParent, defaultAllocateTimeout, nil)
	cols, err := s.store.GetColumns(readCtx, key.tableID, nil)
	cancel()
	if err != nil {
		if readParent.Err() != nil && ctx.Err() == nil {
			return nil, errColdBuildAbandoned
		}
		return nil, err
	}
	if len(cols) == 0 {
		return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", key.tableID))
	}

	s.mu.Lock()
	current, err := s.checkBuildLocked(ctx, key)
	if err == nil && (readParent.Err() != nil || build.allocationWaiters == 0) {
		err = errColdBuildAbandoned
	}
	if err == nil && current == nil {
		build.allocating = true
	}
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
		delete(s.mu.creatorReloads, id)
		if ready := s.mu.creatorReady[id]; ready != nil {
			close(ready)
			delete(s.mu.creatorReady, id)
		}
		resetKey := privateResetKey{txnID: key, tableID: id}
		if previous := s.mu.createdResets[resetKey]; previous != nil {
			previous.retire()
			delete(s.mu.createdResets, resetKey)
		}
		if tc := s.mu.tables[id]; tc != nil {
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
		for _, dc := range tables {
			s.retireTableLocked(dc)
		}
	}
	delete(s.mu.deletes, key)
}

func (s *service) retireTableLocked(dc deleteCtx) {
	// A prior ALTER callback may already have retired the old range.
	// An admitted builder may outlive the lazy deletion marker.
	// Fence its publication even after the store confirms deletion.
	s.bumpGenerationLocked(dc.tableID)
	if _, exists := s.mu.destroyed[dc.tableID]; !exists {
		s.mu.destroyed[dc.tableID] = dc
	}
	if tc := s.mu.tables[dc.tableID]; tc != nil {
		tc.retire()
		delete(s.mu.tables, dc.tableID)
		s.logger.Info(
			"incrservice.cache.deleted",
			zap.Uint64("table-id", dc.tableID),
			zap.Uint32("account-id", dc.accountID),
		)
	}
	for key := range s.mu.private {
		if key.tableID == dc.tableID {
			s.removePrivateLocked(key).retire()
			for _, previous := range s.takeSupersededPrivateLocked(key) {
				previous.retire()
			}
		}
	}
	for key, cache := range s.mu.createdResets {
		if key.tableID == dc.tableID {
			if cache != nil {
				cache.retire()
			}
			delete(s.mu.createdResets, key)
		}
	}
}

func (s *service) getTableCache(tableID uint64) incrTableCache {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.mu.tables[tableID]
}

// The SQL store records the intent with the DDL. The in-memory store has
// no state to recover after a restart.
type deleteJournal interface {
	recordDelete(context.Context, deleteCtx, client.TxnOperator) error
	pendingDeletes(context.Context, uint64) ([]deleteCtx, error)
}

const (
	lazyDeleteInterval = 10 * time.Second
	deletePageSize     = 256
)

func (s *service) destroyTables(ctx context.Context, journal deleteJournal) {
	var before uint64
	var nextScan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-time.After(lazyDeleteInterval):
			if journal != nil && !now.Before(nextScan) {
				before = s.recoverDeletes(ctx, journal, before)
				if before == 0 {
					nextScan = now.Add(time.Minute)
				}
			}
			s.destroyTablesOnce(ctx)
		}
	}
}

// Recover one page per pass. Walk towards smaller IDs so continuous new
// allocations cannot extend a sweep. Restart at the top after the last page
// because the order of DROP commits is independent of table ID.
func (s *service) recoverDeletes(ctx context.Context, journal deleteJournal, before uint64) uint64 {
	ctx, cancel := context.WithTimeout(ctx, lazyDeleteInterval)
	defer cancel()
	pending, err := journal.pendingDeletes(ctx, before)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			s.logger.Warn("read retired auto increment tables", zap.Error(err))
		}
		return before
	}
	s.mu.Lock()
	for _, dc := range pending {
		if _, ok := s.mu.destroyed[dc.tableID]; !ok {
			s.retireTableLocked(dc)
		}
	}
	s.mu.Unlock()
	if len(pending) == deletePageSize {
		return pending[len(pending)-1].tableID
	}
	return 0
}

func (s *service) destroyTablesOnce(ctx context.Context) {
	s.mu.Lock()
	deletes := make([]deleteCtx, 0, len(s.mu.destroyed))
	for _, dc := range s.mu.destroyed {
		if s.mu.generationBuilds[dc.tableID].count != 0 ||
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
