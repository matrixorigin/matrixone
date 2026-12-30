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
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		m = s.getOrCreateTxnMapLocked(txnOp)
	}

	caches := m[tableID]
	for _, col := range cols {
		has := false
		for _, cache := range caches {
			if cache.ColName == col.ColName {
				has = true
				break
			}
		}
		if !has {
			caches = append(caches, col)
		}
	}
	m[tableID] = caches
	return nil
}

func (s *memStore) getOrCreateTxnMapLocked(txnOp client.TxnOperator) map[uint64][]AutoColumn {
	txnKey := string(txnOp.Txn().ID)
	if m, ok := s.uncommitted[txnKey]; ok {
		return m
	}
	m := make(map[uint64][]AutoColumn)
	s.uncommitted[txnKey] = m
	txnOp.AppendEventCallback(
		client.ClosedEvent,
		client.NewTxnEventCallback(
			func(ctx context.Context, txnOp client.TxnOperator, event client.TxnEvent, v any) error {
				txnMeta := event.Txn
				s.Lock()
				defer s.Unlock()
				delete(s.uncommitted, string(txnMeta.ID))
				if txnMeta.Status == txn.TxnStatus_Committed {
					for k, v := range m {
						s.caches[k] = v
					}
				}
				return nil
			}))
	return m
}

func (s *memStore) getOrCloneTxnTableLocked(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) (map[uint64][]AutoColumn, error) {
	if m, ok := s.uncommitted[string(txnOp.Txn().ID)]; ok {
		if _, exists := m[tableID]; exists {
			return m, nil
		}
	}
	cols, ok := s.caches[tableID]
	if !ok {
		return nil, moerr.NewInternalErrorf(ctx, "incrservice: table %d not found in memStore", tableID)
	}
	m := s.getOrCreateTxnMapLocked(txnOp)
	m[tableID] = append([]AutoColumn(nil), cols...)
	return m, nil
}

func (s *memStore) GetColumns(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator) ([]AutoColumn, error) {
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		m = s.uncommitted[string(txnOp.Txn().ID)]
	}
	return append([]AutoColumn(nil), m[tableID]...), nil
}

func (s *memStore) GetColumnValue(ctx context.Context, tableID uint64, colName string, txnOp client.TxnOperator) (uint64, uint64, error) {
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		m = s.uncommitted[string(txnOp.Txn().ID)]
	}
	for _, col := range m[tableID] {
		if col.ColName == colName {
			return col.Offset, col.Step, nil
		}
	}
	return 0, 0, moerr.NewInternalErrorf(ctx, "AUTO_INCREMENT column %q is missing for table %d", colName, tableID)
}

func (s *memStore) Allocate(
	ctx context.Context,
	tableID uint64,
	key string,
	count int,
	txnOp client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	return s.AllocatePlanned(ctx, tableID, key, func(current, step uint64) (uint64, error) {
		return getNext(current, count, step), nil
	}, txnOp)
}

func (s *memStore) AllocatePlanned(
	ctx context.Context,
	tableID uint64,
	key string,
	plan offsetPlan,
	txnOp client.TxnOperator) (uint64, uint64, timestamp.Timestamp, error) {
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		m = s.uncommitted[string(txnOp.Txn().ID)]
	}

	cols, ok := m[tableID]
	if !ok {
		panic("missing incr column record")
	}

	var c *AutoColumn
	for i := range cols {
		if cols[i].ColName == key {
			c = &cols[i]
		}
	}
	if c == nil {
		panic("missing incr column record")
	}

	curr := c.Offset
	next, err := plan(curr, c.Step)
	if err != nil {
		return 0, 0, timestamp.Timestamp{}, err
	}
	if next < curr {
		return 0, 0, timestamp.Timestamp{}, moerr.NewInternalError(ctx, "AUTO_INCREMENT allocation plan moved the offset backwards")
	}
	c.Offset = next
	from, to := getNextRange(curr, next, c.Step)
	time.Sleep(time.Millisecond * 10)
	return from, to, timestamp.Timestamp{}, nil
}

func (s *memStore) UpdateMinValue(
	ctx context.Context,
	tableID uint64,
	col string,
	minValue uint64,
	txnOp client.TxnOperator) error {
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		m = s.uncommitted[string(txnOp.Txn().ID)]
	}

	cols, ok := m[tableID]
	if !ok {
		panic("missing incr column record")
	}

	var c *AutoColumn
	for i := range cols {
		if cols[i].ColName == col {
			c = &cols[i]
		}
	}
	if c == nil {
		panic("missing incr column record")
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
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		var err error
		m, err = s.getOrCloneTxnTableLocked(ctx, tableID, txnOp)
		if err != nil {
			return err
		}
	}
	cols, ok := m[tableID]
	if !ok {
		return moerr.NewInternalErrorf(ctx, "incrservice: table %d not found in memStore", tableID)
	}
	for i := range cols {
		if cols[i].ColName == colName {
			if cols[i].Offset < offset {
				cols[i].Offset = offset
			}
			return nil
		}
	}
	return moerr.NewInternalErrorf(ctx, "incrservice: column %s not found for table %d in memStore", colName, tableID)
}

// ForceSetOffset resets the allocator row at colIndex while preserving its
// storage name. The caller holds the exclusive DDL lock.
func (s *memStore) ForceSetOffset(
	ctx context.Context,
	tableID uint64,
	colIndex int,
	colName string,
	offset uint64,
	txnOp client.TxnOperator,
) error {
	s.Lock()
	defer s.Unlock()
	m := s.caches
	if txnOp != nil {
		var err error
		m, err = s.getOrCloneTxnTableLocked(ctx, tableID, txnOp)
		if err != nil {
			return err
		}
	}
	cols, ok := m[tableID]
	if !ok {
		return moerr.NewInternalErrorf(ctx, "incrservice: table %d not found in memStore", tableID)
	}
	for i := range cols {
		if cols[i].ColIndex == colIndex {
			cols[i].Offset = offset
			return nil
		}
	}
	return moerr.NewInternalErrorf(ctx, "incrservice: column %q at index %d not found for table %d in memStore", colName, colIndex, tableID)
}

func (s *memStore) Delete(
	ctx context.Context,
	tableID uint64) error {
	s.Lock()
	defer s.Unlock()
	delete(s.caches, tableID)
	return nil
}

func (s *memStore) Close() {

}

func getNext(curr uint64, count int, step uint64) uint64 {
	if step == 0 || count <= 0 {
		return curr
	}
	// Bound the count before multiplying and keep the durable offset on its
	// original step, even when the final value is below MaxUint64.
	countInRange := (math.MaxUint64 - curr) / step
	return curr + min(uint64(count), countInRange)*step
}

// getNextRange encodes the reservation (curr, next] as [from, to).
func getNextRange(curr uint64, next uint64, step uint64) (uint64, uint64) {
	if curr == math.MaxUint64 || step > math.MaxUint64-curr {
		return math.MaxUint64, math.MaxUint64
	}
	if next == curr {
		return 0, 0
	}
	return curr + step, next + step
}
