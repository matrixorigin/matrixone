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

// AlterCopyOffset returns the source high-water mark while COPY ALTER holds
// the table's DDL lock. The catalog offset includes reservations. Only reclaim
// a contiguous unused suffix owned by this CN for the same allocator epoch.
// Never open a cache here: a cold lookup would reserve another range.
func AlterCopyOffset(svc AutoIncrementService, tableID uint64, epoch uint32, colIndex int32, persisted uint64) uint64 {
	s, ok := svc.(*service)
	if !ok || persisted == 0 {
		return persisted
	}
	s.mu.Lock()
	table, ok := s.mu.tables[tableID].(*tableCache)
	if !ok || s.mu.closed || table.epoch() != epoch {
		s.mu.Unlock()
		return persisted
	}
	table.acquire()
	s.mu.Unlock()
	defer table.release()

	for _, col := range table.cols {
		if col.ColIndex == int(colIndex) && !col.isInternal {
			if cache := table.getColumnCache(col.ColName); cache != nil {
				return cache.alterCopyOffset(persisted)
			}
		}
	}
	return persisted
}

func (col *columnCache) alterCopyOffset(persisted uint64) uint64 {
	col.RLock()
	defer col.RUnlock()
	if !col.committed || col.retired || col.allocation != nil || col.overflow || col.col.Step != 1 {
		return persisted
	}
	// The wrapped exclusive bound is stored separately. Reclaim the
	// last value first, then continue through any adjacent normal range.
	if col.terminal {
		if persisted == 0 || col.terminalValue != persisted {
			return persisted
		}
		persisted--
	}
	// Ranges are half-open. Walk backwards so a gap (another CN's
	// allocation or an explicit value) always stops reclamation.
	for i := col.ranges.rangeCount() - 1; i >= 0; i-- {
		start, end := col.ranges.values[i*2], col.ranges.values[i*2+1]
		if start == 0 || start >= end || end-1 != persisted {
			break
		}
		persisted = start - 1
	}
	return persisted
}
