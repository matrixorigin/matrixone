// Copyright 2023 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package logtailreplay

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/tidwall/btree"
)

const (
	replayRangeColumns = 2
	replayRangeBlocks  = 4096
	replayChunkRows    = 256
	replayChunkCount   = objectio.BlockMaxRows / replayChunkRows
	replaySmallBlock   = 512
)

type int32Range struct {
	min, max  int32
	populated bool
}

func (r *int32Range) add(v int32) {
	if !r.populated {
		r.min, r.max, r.populated = v, v, true
		return
	}
	r.min = min(r.min, v)
	r.max = max(r.max, v)
}

// An empty range has only NULLs (or no inserts). Missing coverage is
// represented by a missing column or summary, never by an empty range.
func (r int32Range) excludes(v int32) bool {
	return !r.populated || v < r.min || v > r.max
}

type rangeColumn struct {
	seq    uint16
	name   string
	bounds int32Range
}

type chunkRanges [replayRangeColumns][replayChunkCount]int32Range

// A published summary, including its optional chunk array, is immutable.
// Neither structure points into a replay batch.
type blockRangeSummary struct {
	block     types.Blockid
	cols      [replayRangeColumns]rangeColumn
	chunks    *chunkRanges
	smallRows int
	occupied  uint32
}

func (s *blockRangeSummary) less(other *blockRangeSummary) bool {
	return s.block.Compare(&other.block) < 0
}

type rangeInput struct {
	seq  uint16
	name string
	vec  *vector.Vector
}

func replayRangeInputs(b *ReplayBatch, pk int) (cols [replayRangeColumns]rangeInput) {
	if b == nil {
		return
	}
	n := 0
	for pos := 2; pos < len(b.Attrs) && pos < len(b.Vecs) && pos-2 < objectio.SEQNUM_UPPER; pos++ {
		seq := pos - 2
		if seq == pk {
			continue
		}
		if v := b.Int32Column(uint16(seq), b.Attrs[pos]); v != nil {
			cols[n] = rangeInput{uint16(seq), b.Attrs[pos], v}
			n++
			if n == len(cols) {
				break
			}
		}
	}
	return
}

// Called before inserting the first row of each contiguous physical block
// run. A later run for the same block merges with the already published
// bounds, even when a batch is interleaved or offsets are out of order.
func (p *PartitionState) addRowRanges(ids []types.Rowid, start int, block types.Blockid, inputs [replayRangeColumns]rangeInput) int {
	end := start + 1
	for end < len(ids) && ids[end].CloneBlockID() == block {
		end++
	}
	var old *blockRangeSummary
	if p.blockRanges != nil {
		old, _ = p.blockRanges.Get(&blockRangeSummary{block: block})
	}
	if inputs[0].vec == nil {
		if old != nil {
			p.dropRowRange(block)
		}
		return end
	}
	if old == nil {
		if len(ids) == 1 || p.blockRanges != nil && p.blockRanges.Len() >= replayRangeBlocks {
			return end
		}
		// A partial GC, an ineligible batch or an exhausted budget may have
		// left an unsummarized prefix. Only start coverage on a proven empty block.
		occupied := false
		p.rows.Ascend(&RowEntry{BlockID: block, Time: types.MaxTs()}, func(e *RowEntry) bool {
			occupied = e.BlockID == block
			return false
		})
		if occupied {
			return end
		}
	}
	s := &blockRangeSummary{block: block}
	if old != nil {
		*s = *old
		if old.chunks != nil {
			chunks := *old.chunks
			s.chunks = &chunks
		}
	}
	if s.chunks == nil {
		s.smallRows += end - start
		if s.smallRows > replaySmallBlock {
			s.chunks = new(chunkRanges)
			// The earlier small runs only recorded block bounds. Seed each
			// occupied chunk with that conservative superset before expanding.
			for col, c := range s.cols {
				for j := range s.chunks[col] {
					if s.occupied&(1<<j) != 0 {
						s.chunks[col][j] = c.bounds
					}
				}
			}
		}
	}
	covered := false
	for i, in := range inputs {
		c := &s.cols[i]
		if in.vec == nil || old != nil && (c.seq != in.seq || c.name != in.name) {
			*c = rangeColumn{}
			continue
		}
		c.seq, c.name = in.seq, in.name
		covered = true
		values := vector.MustFixedColNoTypeCheck[int32](in.vec)
		nullable := in.vec.HasNull()
		for j := start; j < end; j++ {
			if nullable && in.vec.IsNull(uint64(j)) {
				continue
			}
			v := values[j]
			c.bounds.add(v)
			chunk := ids[j].GetRowOffset() / replayChunkRows
			if chunk < replayChunkCount {
				if s.chunks != nil {
					s.chunks[i][chunk].add(v)
				} else {
					s.occupied |= 1 << chunk
				}
			}
		}
	}
	if !covered {
		p.dropRowRange(block)
		return end
	}
	if p.blockRanges == nil {
		p.blockRanges = btree.NewBTreeGOptions((*blockRangeSummary).less, btree.Options{Degree: 32, NoLocks: true})
	}
	p.blockRanges.Set(s)
	return end
}

func (p *PartitionState) dropRowRange(block types.Blockid) {
	if p.blockRanges != nil {
		p.blockRanges.Delete(&blockRangeSummary{block: block})
		if p.blockRanges.Len() == 0 {
			p.blockRanges = nil
		}
	}
}

type rowRangeDropper struct {
	last  types.Blockid
	has   bool
	drops int
}

func (d *rowRangeDropper) drop(p *PartitionState, block types.Blockid) {
	if p.blockRanges == nil || d.has && d.last == block {
		return
	}
	d.last = block
	d.has = true
	d.drops++
	p.dropRowRange(block)
}

// User deletes can only widen the retained superset. Physical GC instead
// invalidates coverage, including when only part of the block was collected.
func (p *PartitionState) removeReplayRow(e *RowEntry, dropper *rowRangeDropper) {
	p.rows.Delete(e)
	if dropper != nil {
		dropper.drop(p, e.BlockID)
		return
	}
	p.dropRowRange(e.BlockID)
}
