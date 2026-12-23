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
	"math"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

type memStore struct {
	sync.Mutex
	caches      map[uint64][]AutoColumn
	uncommitted map[string]map[uint64][]AutoColumn
}

// NewMemStore new mem store
func NewMemStore() IncrValueStore {
	return &memStore{
		caches:      make(map[uint64][]AutoColumn),
		uncommitted: make(map[string]map[uint64][]AutoColumn),
	}
}

func (s *memStore) NewTxnOperator(_ context.Context) client.TxnOperator {
	return nil
}

func (s *memStore) SelectAll(_ context.Context, _ uint64, _ client.TxnOperator) (string, error) {
	return "", nil
}

func (s *memStore) Create(
	ctx context.Context,
	tableID uint64,
	cols []AutoColumn,
	txnOp client.TxnOperator) error {
	txnKey, err := s.prepareTxnMap(ctx, txnOp, tableID, true)
	if err != nil {
		return err
	}
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		m = s.uncommitted[txnKey]
		if m == nil {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	}

	caches := m[tableID]
	for _, col := range cols {
		col.ColName = sqlcompat.ToLower(col.ColName)
		has := false
		for _, cache := range caches {
			if cache.ColName == col.ColName {
				has = true
				break
			}
		}
		if !has {
			col.epoch = 0
			caches = append(caches, col)
		}
	}
	m[tableID] = caches
	return nil
}

// Register outside the store lock: ClosedEvent runs under the transaction
// lock and takes the store lock to publish or discard its private counters.
func (s *memStore) prepareTxnMap(
	ctx context.Context,
	txnOp client.TxnOperator,
	tableID uint64,
	creating bool,
) (key string, err error) {
	if txnOp == nil {
		return "", nil
	}
	key = string(txnOp.Txn().ID)
	s.Lock()
	exists := s.uncommitted[key] != nil
	_, committed := s.caches[tableID]
	s.Unlock()
	if exists {
		return key, nil
	}
	if !creating && !committed {
		return "", moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}

	// Rollback may win before registration. AppendEventCallback rejects a
	// closed transaction; never publish a new private map in that case.
	defer func() {
		if recover() != nil {
			err = moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
	}()
	closed := false
	txnOp.AppendEventCallback(
		client.ClosedEvent,
		client.NewTxnEventCallback(
			func(_ context.Context, _ client.TxnOperator, event client.TxnEvent, _ any) error {
				s.Lock()
				defer s.Unlock()
				closed = true
				m := s.uncommitted[key]
				delete(s.uncommitted, key)
				if event.Txn.Status == txn.TxnStatus_Committed {
					for k, v := range m {
						s.caches[k] = v
					}
				}
				return nil
			}))
	s.Lock()
	defer s.Unlock()
	if closed {
		return "", moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if s.uncommitted[key] == nil {
		// A peer may have removed the table while we registered the
		// callback. Do not publish a private map for a failed lookup.
		m := make(map[uint64][]AutoColumn)
		if !creating {
			cols, committed := s.caches[tableID]
			if !committed {
				return "", moerr.NewTxnNeedRetryWithDefChanged(ctx)
			}
			m[tableID] = append([]AutoColumn(nil), cols...)
		}
		s.uncommitted[key] = m
	}
	return key, nil
}

func (s *memStore) getOrCloneTxnTableLocked(
	ctx context.Context,
	tableID uint64,
	txnKey string,
) (map[uint64][]AutoColumn, error) {
	m := s.uncommitted[txnKey]
	if m == nil {
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if _, exists := m[tableID]; exists {
		return m, nil
	}
	cols, ok := s.caches[tableID]
	if !ok {
		return nil, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	m[tableID] = append([]AutoColumn(nil), cols...)
	return m, nil
}

func (s *memStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator) ([]AutoColumn, error) {
	var txnKey string
	if txnOp != nil {
		txnKey = string(txnOp.Txn().ID)
	}
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		if private := s.uncommitted[txnKey]; private[tableID] != nil {
			m = private
		}
	}
	// As in the SQL store, callers can adjust their snapshot independently.
	return append([]AutoColumn(nil), m[tableID]...), nil
}

func (s *memStore) Allocate(
	ctx context.Context,
	tableID uint64,
	key string,
	count int,
	txnOp client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	return s.allocate(ctx, tableID, key, func(current, step uint64) (uint64, error) {
		return getNext(current, count, int(step)), nil
	}, txnOp)
}

func (s *memStore) AllocateBatch(
	ctx context.Context,
	tableID uint64,
	key string,
	plan func(uint64, uint64) (uint64, error),
	txnOp client.TxnOperator,
) (timestamp.Timestamp, error) {
	_, _, ts, err := s.allocate(ctx, tableID, key, plan, txnOp)
	return ts, err
}

func (s *memStore) allocate(
	ctx context.Context,
	tableID uint64,
	key string,
	plan func(uint64, uint64) (uint64, error),
	txnOp client.TxnOperator,
) (uint64, uint64, timestamp.Timestamp, error) {
	var txnKey string
	if txnOp != nil {
		txnKey = string(txnOp.Txn().ID)
	}
	s.Lock()
	defer s.Unlock()
	if err := ctx.Err(); err != nil {
		return 0, 0, timestamp.Timestamp{}, err
	}
	m := s.caches
	if txnOp != nil {
		m = s.uncommitted[txnKey]
	}

	cols, ok := m[tableID]
	if !ok {
		return 0, 0, timestamp.Timestamp{}, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}

	key = sqlcompat.ToLower(key)
	var c *AutoColumn
	for i := range cols {
		if sameColumnName(cols[i].ColName, key) {
			c = &cols[i]
		}
	}
	if c == nil {
		return 0, 0, timestamp.Timestamp{}, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}

	// ForceSetOffset publishes the reset epoch and offset under this lock.
	if view, ok := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch); ok && txnOp == nil &&
		c.epoch != 0 && c.epoch != view.epoch {
		return 0, 0, timestamp.Timestamp{}, moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	curr := c.Offset
	next, err := plan(curr, c.Step)
	if err != nil {
		return 0, 0, timestamp.Timestamp{}, err
	}
	c.Offset = next
	from, to := getNextRange(curr, next, int(c.Step))
	time.Sleep(time.Millisecond * 10)
	return from, to, timestamp.Timestamp{}, nil
}

func (s *memStore) UpdateMinValue(
	ctx context.Context,
	tableID uint64,
	col string,
	minValue uint64,
	txnOp client.TxnOperator) error {
	var txnKey string
	if txnOp != nil {
		txnKey = string(txnOp.Txn().ID)
	}
	s.Lock()
	defer s.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	m := s.caches
	if txnOp != nil {
		m = s.uncommitted[txnKey]
	}

	cols, ok := m[tableID]
	if !ok {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}

	col = sqlcompat.ToLower(col)
	var c *AutoColumn
	for i := range cols {
		if sameColumnName(cols[i].ColName, col) {
			c = &cols[i]
		}
	}
	if c == nil {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}

	if view, ok := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch); ok && txnOp == nil &&
		c.epoch != 0 && c.epoch != view.epoch {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if c.Offset < minValue {
		c.Offset = minValue
	}
	return nil
}

func (s *memStore) SetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	txnKey, err := s.prepareTxnMap(ctx, txnOp, tableID, false)
	if err != nil {
		return err
	}
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		m, err = s.getOrCloneTxnTableLocked(ctx, tableID, txnKey)
		if err != nil {
			return err
		}
	}
	cols, ok := m[tableID]
	if !ok {
		return moerr.NewInternalErrorf(ctx, "incrservice: table %d not found in memStore", tableID)
	}
	colName = sqlcompat.ToLower(colName)
	for i := range cols {
		if sameColumnName(cols[i].ColName, colName) {
			if cols[i].Offset < offset {
				cols[i].Offset = offset
			}
			return nil
		}
	}
	return moerr.NewInternalErrorf(ctx, "incrservice: column %s not found for table %d in memStore", colName, tableID)
}

// ForceSetOffset sets the offset of an auto-increment column to any value,
// bypassing the monotonic guard. Only called from service.SetOffset during
// ALTER TABLE AUTO_INCREMENT, which holds an exclusive DDL lock.
func (s *memStore) ForceSetOffset(
	ctx context.Context,
	tableID uint64,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	txnKey, err := s.prepareTxnMap(ctx, txnOp, tableID, false)
	if err != nil {
		return err
	}
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		m, err = s.getOrCloneTxnTableLocked(ctx, tableID, txnKey)
		if err != nil {
			return err
		}
	}
	cols, ok := m[tableID]
	if !ok {
		return moerr.NewInternalErrorf(ctx, "incrservice: table %d not found in memStore", tableID)
	}
	colName = sqlcompat.ToLower(colName)
	matched := 0
	for i := range cols {
		if sameColumnName(cols[i].sqlName(), colName) {
			matched++
			cols[i].Offset = offset
			if view, ok := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch); ok {
				for j := range cols {
					cols[j].epoch = view.epoch
				}
			}
		}
	}
	if matched == 1 {
		return nil
	}
	if matched > 1 {
		return moerr.NewInternalErrorf(ctx, "incrservice: duplicate AUTO_INCREMENT column %s for table %d", colName, tableID)
	}
	return moerr.NewInternalErrorf(ctx, "incrservice: column %s not found for table %d in memStore", colName, tableID)
}

func (s *memStore) RenameColumn(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	colIndex int,
	txnOp client.TxnOperator) error {
	txnKey, err := s.prepareTxnMap(ctx, txnOp, tableID, false)
	if err != nil {
		return err
	}
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		var err error
		m, err = s.getOrCloneTxnTableLocked(ctx, tableID, txnKey)
		if err != nil {
			return err
		}
	}
	cols, ok := m[tableID]
	if !ok {
		return moerr.NewInternalErrorf(ctx, "incrservice: table %d not found in memStore", tableID)
	}
	oldName = sqlcompat.ToLower(oldName)
	newName = sqlcompat.ToLower(newName)
	op := renameColumnOp{oldName: oldName, newName: newName, colIndex: colIndex}
	for i := range cols {
		if cols[i].ColIndex == colIndex && op.matches(cols[i]) {
			op.apply(&cols[i])
			if view, ok := ctx.Value(autoIncrementEpochKey{}).(autoIncrementEpoch); ok {
				for j := range cols {
					cols[j].epoch = view.epoch
				}
			}
			return nil
		}
	}
	return moerr.NewInternalErrorf(ctx, "incrservice: column %s at index %d not found for table %d", oldName, colIndex, tableID)
}

func sameColumnName(left, right string) bool {
	return sqlcompat.ToLower(left) == sqlcompat.ToLower(right)
}

func (s *memStore) Delete(
	ctx context.Context,
	tableID uint64, _ timestamp.Timestamp) (timestamp.Timestamp, error) {
	s.Lock()
	defer s.Unlock()
	// Physical IDs are never reused. Retire private copies of this
	// generation too, so a later transaction callback cannot resurrect it.
	delete(s.caches, tableID)
	for key, tables := range s.uncommitted {
		if _, exists := tables[tableID]; exists {
			delete(tables, tableID)
			if len(tables) == 0 {
				delete(s.uncommitted, key)
			}
		}
	}
	return timestamp.Timestamp{}, nil
}

func (s *memStore) Close() {

}

func getNext(curr uint64, count, step int) uint64 {
	n := uint64(count * step)
	diff := math.MaxUint64 - curr
	if diff <= n {
		return math.MaxUint64
	}
	return curr + n
}

// [from, to)
func getNextRange(curr uint64, next uint64, step int) (uint64, uint64) {
	if curr == math.MaxUint64 && next == math.MaxUint64 {
		return math.MaxUint64, math.MaxUint64
	}
	return curr + uint64(step), next + uint64(step)
}
