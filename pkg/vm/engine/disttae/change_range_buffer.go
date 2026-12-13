// Copyright 2026 Matrix Origin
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

package disttae

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

const bufferedChangeBatchOverhead = int64(256)

type queuedChangeBatch struct {
	data          *batch.Batch
	tombstone     *batch.Batch
	hint          engine.ChangesHandle_Hint
	mp            *mpool.MPool
	reservedBytes int64
}

func (b queuedChangeBatch) clean(fallback *mpool.MPool) {
	allocator := b.mp
	if allocator == nil {
		allocator = fallback
	}
	if b.data != nil {
		b.data.Clean(allocator)
	}
	if b.tombstone != nil {
		b.tombstone.Clean(allocator)
	}
}

// changeRangeBuffer keeps replay private until the range can be delivered.
// Once the shared budget rejects a reservation, the existing prefix and the
// rest of the range go to a single local spill file in production order.
type changeRangeBuffer struct {
	resources engine.VisibleStateRecoveryResources
	queued    []queuedChangeBatch
	file      *os.File
	writer    *bufio.Writer
	reader    *bufio.Reader
	spilled   int
}

func (s *changeRangeBuffer) add(ctx context.Context, next queuedChangeBatch) error {
	if s.file == nil {
		// A short replay batch can retain the reader's full vector capacity.
		bytes := bufferedChangeBatchOverhead + int64(next.data.Allocated()) + int64(next.tombstone.Allocated())
		err := s.resources.ReserveBuffer(bytes)
		if err == nil {
			next.reservedBytes = bytes
			s.queued = append(s.queued, next)
			return nil
		}
		if !moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity) {
			next.clean(nil)
			return err
		}
		if err = s.startSpill(ctx); err != nil {
			next.clean(nil)
			return err
		}
	}
	defer next.clean(nil)
	return s.writeSpill(ctx, next)
}

func (s *changeRangeBuffer) startSpill(ctx context.Context) error {
	file, err := os.CreateTemp("", "mo-change-replay-*")
	if err != nil {
		return err
	}
	s.file = file
	s.writer = bufio.NewWriter(file)
	for i, item := range s.queued {
		if err = s.writeSpill(ctx, item); err != nil {
			return err
		}
		item.clean(nil)
		s.release(item.reservedBytes)
		s.queued[i] = queuedChangeBatch{}
	}
	s.queued = nil
	return nil
}

const (
	changeSpillHasData byte = 1 << iota
	changeSpillHasTombstone
)

func (s *changeRangeBuffer) writeSpill(ctx context.Context, item queuedChangeBatch) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	header := [2]byte{byte(item.hint), 0}
	if item.data != nil {
		header[1] |= changeSpillHasData
	}
	if item.tombstone != nil {
		header[1] |= changeSpillHasTombstone
	}
	if _, err := s.writer.Write(header[:]); err != nil {
		return err
	}
	if item.data != nil {
		if err := item.data.MarshalBinaryTo(s.writer); err != nil {
			return err
		}
	}
	if item.tombstone != nil {
		if err := item.tombstone.MarshalBinaryTo(s.writer); err != nil {
			return err
		}
	}
	s.spilled++
	return nil
}

func (s *changeRangeBuffer) finish() error {
	if s.writer == nil {
		return nil
	}
	if err := s.writer.Flush(); err != nil {
		return err
	}
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	s.writer = nil
	s.reader = bufio.NewReader(s.file)
	return nil
}

func (s *changeRangeBuffer) hasNext() bool {
	return len(s.queued) != 0 || s.spilled != 0
}

func (s *changeRangeBuffer) next(mp *mpool.MPool) (data, tombstone *batch.Batch, hint engine.ChangesHandle_Hint, err error) {
	if s.reader == nil {
		item := s.queued[0]
		s.queued[0] = queuedChangeBatch{}
		s.queued = s.queued[1:]
		s.release(item.reservedBytes)
		return item.data, item.tombstone, item.hint, nil
	}

	var header [2]byte
	if _, err = io.ReadFull(s.reader, header[:]); err != nil {
		return nil, nil, engine.ChangesHandle_Tail_done, err
	}
	item := queuedChangeBatch{hint: engine.ChangesHandle_Hint(header[0]), mp: mp}
	defer func() {
		if err != nil {
			item.clean(nil)
		}
	}()
	if header[1]&changeSpillHasData != 0 {
		item.data = batch.NewOffHeapWithSize(0)
		if err = item.data.UnmarshalFromReader(s.reader, mp); err != nil {
			return nil, nil, engine.ChangesHandle_Tail_done, err
		}
	}
	if header[1]&changeSpillHasTombstone != 0 {
		item.tombstone = batch.NewOffHeapWithSize(0)
		if err = item.tombstone.UnmarshalFromReader(s.reader, mp); err != nil {
			return nil, nil, engine.ChangesHandle_Tail_done, err
		}
	}
	s.spilled--
	return item.data, item.tombstone, item.hint, nil
}

func (s *changeRangeBuffer) close(mp *mpool.MPool) error {
	for _, item := range s.queued {
		item.clean(mp)
		s.release(item.reservedBytes)
	}
	s.queued = nil
	if s.file == nil {
		return nil
	}
	file := s.file
	s.file = nil
	s.writer = nil
	s.reader = nil
	s.spilled = 0
	return errors.Join(file.Close(), os.Remove(file.Name()))
}

func (s *changeRangeBuffer) release(bytes int64) {
	if bytes > 0 && s.resources != nil {
		s.resources.ReleaseBuffer(bytes)
	}
}
