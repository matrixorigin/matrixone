// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_scan

import (
	"cmp"
	"container/heap"
	"context"
	"io"
	"os"
	"slices"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/spillutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// All lanes append to one anonymous file. Only the last EOF reads it.
// Never keep a per-key list during merge: one key can span every run.
type witnessSpill struct {
	proc *process.Process
	file *os.File
	fd   *process.ExecutionSpillFDReservation
	disk *process.ExecutionSpillDiskReservation
	end  int64
	runs witnessRuns
}

func (s *witnessSpill) close() error {
	var err error
	if s.file != nil {
		err = s.file.Close()
	}
	s.fd.Release()
	s.disk.Release()
	*s = witnessSpill{}
	return err
}

func (s *witnessSpill) open(ctx context.Context) error {
	fs, err := s.proc.GetSpillFileService()
	if err != nil {
		return err
	}
	budget, err := s.proc.GetExecutionResourceBudget()
	if err != nil {
		return err
	}
	if s.fd, err = budget.ReserveSpillFD(1); err != nil {
		return err
	}
	if s.disk, err = budget.ReserveSpillDisk(0); err != nil {
		return err
	}
	s.file, err = fs.CreateAndRemoveFile(ctx, "witness_"+uuid.NewString())
	return err
}

func sortWitnessRows(rows []witnessRow) {
	slices.SortFunc(rows, func(a, b witnessRow) int { return cmp.Compare(a.key, b.key) })
}

// Called with the set locked, or exclusively after the last EOF.
func (s *witnessSet) flush(ctx context.Context) (err error) {
	defer func() { err = hashbuild.TerminalBudgetErrorForOperator(ctx, "shared scan", err) }()
	if s.file == nil {
		if err := s.open(ctx); err != nil {
			return err
		}
	}
	sortWitnessRows(s.rows)
	if err := ctx.Err(); err != nil {
		return err
	}
	data := types.EncodeSlice(s.rows)
	n, err := spillutil.NewDiskReservationWriter(s.file, s.disk).Write(data)
	if err != nil {
		return err
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	s.runs = append(s.runs, witnessRun{offset: s.end, left: len(s.rows)})
	s.end += int64(n)
	s.rows = s.rows[:0]
	return nil
}

type witnessRun struct {
	offset    int64
	left      int
	buf, rows []witnessRow
}

func (r *witnessRun) refill(f *os.File) error {
	if r.left == 0 {
		return nil
	}
	r.rows = r.buf[:min(len(r.buf), r.left)]
	n, err := f.ReadAt(types.EncodeSlice(r.rows), r.offset)
	if err != nil {
		return err
	}
	r.offset += int64(n)
	r.left -= len(r.rows)
	return nil
}

type witnessRuns []witnessRun

func (h witnessRuns) Len() int           { return len(h) }
func (h witnessRuns) Less(i, j int) bool { return h[i].rows[0].key < h[j].rows[0].key }
func (h witnessRuns) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *witnessRuns) Push(x any)        { *h = append(*h, x.(witnessRun)) }
func (h *witnessRuns) Pop() any          { *h = (*h)[:len(*h)-1]; return nil }

func (s *witnessSet) startMerge(ctx context.Context) error {
	if s.file == nil {
		if len(s.rows) != 0 {
			sortWitnessRows(s.rows)
			s.runs = witnessRuns{{rows: s.rows}}
		}
		return ctx.Err()
	}
	if len(s.rows) != 0 {
		if err := s.flush(ctx); err != nil {
			return err
		}
	}
	// At most 3077 runs for 2^31 rows. Reuse the sort buffer.
	size := min(256, cap(s.rows)/len(s.runs))
	for i := range s.runs {
		if err := ctx.Err(); err != nil {
			return err
		}
		r := &s.runs[i]
		r.buf = s.rows[i*size : (i+1)*size]
		if err := r.refill(s.file); err != nil {
			return err
		}
	}
	heap.Init(&s.runs)
	return nil
}

// Consume a complete group. All surviving copies have the same K and V.
func (s *witnessSet) group(ctx context.Context) (winner witnessRow, count int, err error) {
	winner = s.runs[0].rows[0]
	for i := 0; len(s.runs) > 0; i++ {
		if i%8192 == 0 && ctx.Err() != nil {
			return winner, 0, ctx.Err()
		}
		run := &s.runs[0]
		a := run.rows[0]
		if a.key != winner.key {
			break
		}
		if i > 0 {
			winner.combine(a)
		}
		run.rows = run.rows[1:]
		if len(run.rows) == 0 {
			if err = run.refill(s.file); err != nil {
				return winner, 0, err
			}
			if len(run.rows) == 0 {
				heap.Pop(&s.runs)
				continue
			}
		}
		if len(s.runs) > 1 {
			heap.Fix(&s.runs, 0)
		}
	}
	if winner.different && !winner.conflict {
		count = int(winner.copies)
	}
	return
}
