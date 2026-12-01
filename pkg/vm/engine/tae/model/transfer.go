// Copyright 2021 Matrix Origin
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

package model

import (
	"context"
	"path"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

type PageT[T refs.IRef] interface {
	refs.IRef
	Pin() *refs.PinnedItem[T]
	TTL() uint8 // 0 skip, 1 clear memory, 2 clear disk
	ID() *ID
	Length() int
	Clear()
}

type TransferTable[T PageT[T]] struct {
	sync.RWMutex
	pages        map[ID]*refs.PinnedItem[T]
	deletedPages []*refs.PinnedItem[T]
}

func NewTransferTable[T PageT[T]](ctx context.Context, fs fileservice.FileService) (*TransferTable[T], error) {
	for dir, err := range fs.List(ctx, "transfer") {
		if err != nil {
			return nil, err
		}
		ctx, cancel := context.WithTimeoutCause(ctx, 5*time.Second, moerr.CauseNewTransferTable)
		err := fs.Delete(ctx, path.Join("transfer", dir.Name))
		err = moerr.AttachCause(ctx, err)
		cancel()
		if err != nil {
			return nil, err
		}
	}
	table := &TransferTable[T]{
		pages: make(map[ID]*refs.PinnedItem[T]),
	}
	return table, nil
}

func (table *TransferTable[T]) Pin(id ID) (pinned *refs.PinnedItem[T], err error) {
	table.RLock()
	defer table.RUnlock()
	var found bool
	if pinned, found = table.pages[id]; !found {
		err = moerr.GetOkExpectedEOB()
	} else {
		pinned = pinned.Item().Pin()
	}
	return
}

func (table *TransferTable[T]) Len() int {
	table.RLock()
	defer table.RUnlock()
	return len(table.pages)
}

// prepareTTL returns the pages to clear from memory and the ones to close. The
// latter leave the table here, so that only the caller drops the table's
// reference: DeletePage and Close cannot find them any more.
func (table *TransferTable[T]) prepareTTL() (mem, disk []*refs.PinnedItem[T]) {
	table.Lock()
	defer table.Unlock()
	for id, page := range table.pages {
		opt := page.Item().TTL()
		if opt == clearMemory {
			mem = append(mem, page)
		} else if opt == clearDisk {
			disk = append(disk, page)
			delete(table.pages, id)
		}
	}
	disk = append(disk, table.deletedPages...)
	table.deletedPages = nil
	return
}

func (table *TransferTable[T]) executeTTL(mem, disk []*refs.PinnedItem[T]) {
	for _, page := range mem {
		page.Val.Clear()
	}
	for _, pinned := range disk {
		pinned.Close()
	}
}

func (table *TransferTable[T]) RunTTL() {
	now := time.Now()
	mem, disk := table.prepareTTL()
	table.executeTTL(mem, disk)
	v2.TransferTableRunTTLDurationHistogram.Observe(time.Since(now).Seconds())
}

func (table *TransferTable[T]) AddPage(page T) (dup bool) {
	pinned := page.Pin()
	defer func() {
		if dup {
			pinned.Close()
		}
	}()
	table.Lock()
	defer table.Unlock()
	id := *page.ID()
	if _, found := table.pages[id]; found {
		dup = true
		return
	}
	table.pages[id] = pinned

	v2.TaskMergeTransferPageLengthGauge.Add(float64(page.Length()))
	return
}

func (table *TransferTable[T]) DeletePage(id *ID) (deleted bool) {
	table.Lock()
	defer table.Unlock()
	if _, deleted = table.pages[*id]; !deleted {
		return
	}
	table.deletedPages = append(table.deletedPages, table.pages[*id])
	delete(table.pages, *id)

	return
}

func (table *TransferTable[T]) Close() {
	table.Lock()
	pages := table.pages
	deletedPages := table.deletedPages
	table.pages = make(map[ID]*refs.PinnedItem[T])
	table.deletedPages = nil
	table.Unlock()
	for _, item := range pages {
		item.Close()
	}
	for _, item := range deletedPages {
		item.Close()
	}
}
