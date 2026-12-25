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

package lockservice

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
)

func (s *service) GetWaitingList(
	ctx context.Context,
	txnID []byte) (bool, []pb.WaitTxn, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, err
	}
	txn := s.activeTxnHolder.getActiveTxn(txnID, false, "")
	if txn == nil {
		return false, nil, nil
	}
	v := txn.toWaitTxn(s.serviceID, false)
	if v.CreatedOn == s.serviceID {
		values := make([]pb.WaitTxn, 0, 1)
		_, err := txn.fetchWhoWaitingMe(
			ctx,
			s.serviceID,
			txnID,
			func(w pb.WaitTxn, waiterAddress string) bool {
				w.WaiterAddress = waiterAddress
				values = append(values, w)
				return true
			},
			func(_ context.Context, group uint32, table uint64) (lockTable, error) {
				return s.getLockTable(ctx, group, table)
			})
		if err == errWaitSnapshotRetired {
			return false, nil, nil
		}
		if err != nil {
			return false, nil, err
		}
		return true, values, nil
	}

	waitingList, err := s.getTxnWaitingListOnRemote(ctx, txnID, v.CreatedOn)
	if err != nil {
		return false, nil, err
	}
	return true, waitingList, nil
}

func (s *service) GetLockHolder(
	ctx context.Context,
	tableID uint64,
	row []byte,
	options pb.LockOptions) (pb.WaitTxn, bool, error) {
	if err := ctx.Err(); err != nil {
		return pb.WaitTxn{}, false, err
	}
	if err := s.wait(ctx); err != nil {
		return pb.WaitTxn{}, false, err
	}
	if err := ctx.Err(); err != nil {
		return pb.WaitTxn{}, false, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return pb.WaitTxn{}, false, err
		}
		l, err := s.getLockTableWithCreate(ctx, options.Group, tableID, [][]byte{row}, options.Sharding)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) {
				continue
			}
			return pb.WaitTxn{}, false, err
		}

		bind := l.getBind()
		s.bindChangeMu.RLock()
		current := s.tableGroups.get(bind.Group, bind.Table)
		if current == nil || current.getBind().Changed(bind) {
			s.bindChangeMu.RUnlock()
			continue
		}
		if lockTableGetLockHolderNeedsBindChangeLock(current) {
			holder, ok, err := current.getLockHolder(ctx, row)
			s.bindChangeMu.RUnlock()
			if !moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) {
				return holder, ok, err
			}
			continue
		}
		s.bindChangeMu.RUnlock()

		holder, ok, err := current.getLockHolder(ctx, row)
		if moerr.IsMoErrCode(err, moerr.ErrLockTableBindChanged) {
			continue
		}
		if err != nil {
			return pb.WaitTxn{}, false, err
		}
		if !s.isCurrentLockTable(current) {
			continue
		}
		return holder, ok, nil
	}
}

func lockTableGetLockHolderNeedsBindChangeLock(l lockTable) bool {
	switch l.(type) {
	case *remoteLockTable, *localLockTableProxy:
		return false
	default:
		return true
	}
}

func (s *service) isCurrentLockTable(l lockTable) bool {
	bind := l.getBind()
	s.bindChangeMu.RLock()
	defer s.bindChangeMu.RUnlock()

	current := s.tableGroups.get(bind.Group, bind.Table)
	return current == l && !current.getBind().Changed(bind)
}

func (s *service) ForceRefreshLockTableBinds(
	targets []uint64,
	matcher func(bind pb.LockTable) bool) {
	contains := func(id uint64, l lockTable) bool {
		if len(targets) == 0 {
			return true
		}

		for _, v := range targets {
			if v != id {
				continue
			}
			if matcher == nil {
				return true
			}
			bind := l.getBind()
			if proxy, ok := l.(*localLockTableProxy); ok {
				l = proxy.remote
			}
			if remote, ok := l.(*remoteLockTable); ok {
				bind.SourceEpoch = remote.sourceEpoch
			}
			return matcher(bind)
		}
		return false
	}

	s.tableGroups.removeWithFilter(contains, closeReasonBindChanged)
}

func (s *service) GetLockTableBind(
	group uint32,
	tableID uint64) (pb.LockTable, error) {
	l, err := s.getLockTable(context.Background(), group, tableID)
	if err != nil {
		return pb.LockTable{}, err
	}
	if l == nil {
		return pb.LockTable{}, nil
	}
	return l.getBind(), nil
}

func (s *service) GetLatestLockTableBind(bind pb.LockTable) (pb.LockTable, error) {
	requestAllocator := s.allocatorStateSnapshot()
	newBind, allocator, err := getLockTableBindWithContext(
		context.Background(),
		s.remote.client,
		bind.Group,
		bind.Table,
		bind.OriginTable,
		s.serviceID,
		bind.Sharding)
	if err != nil {
		return pb.LockTable{}, err
	}
	if _, accepted := s.observeAllocatorStateWithHoldersFromSnapshot(
		"latest-bind",
		allocator,
		requestAllocator,
		true,
		s.tableGroups); !accepted {
		return pb.LockTable{}, ErrLockTableBindChanged
	}
	return newBind, nil
}

func (s *service) IterLocks(fn func(tableID uint64, keys [][]byte, lock Lock) bool) {
	var lockTables []*localLockTable
	s.tableGroups.iter(func(_ uint64, v lockTable) bool {
		l, ok := v.(*localLockTable)
		if !ok {
			return true
		}
		lockTables = append(lockTables, l)
		return true
	})

	for _, l := range lockTables {
		keys := make([][]byte, 0, 2)
		ok := func() bool {
			stop := false
			l.mu.RLock()
			defer l.mu.RUnlock()
			l.mu.store.Iter(func(key []byte, lock Lock) bool {
				keys = append(keys, key)
				if lock.isLockRangeStart() {
					return true
				}
				stop = !fn(l.bind.OriginTable, keys, lock)
				keys = keys[:0]
				return !stop
			})
			return !stop
		}()
		if !ok {
			return
		}
	}
}

func (s *service) CloseRemoteLockTable(
	group uint32,
	tableID uint64,
	version uint64) (bool, error) {
	removed := false
	s.tableGroups.removeWithFilter(func(id uint64, lt lockTable) bool {
		ok := id == tableID &&
			lt.getBind().Version == version &&
			lt.getBind().Group == group
		if ok {
			removed = ok
		}
		return ok
	}, closeReasonBindChanged)
	return removed, nil
}
