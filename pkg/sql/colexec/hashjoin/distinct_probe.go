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

package hashjoin

import (
	"bytes"
	"encoding/binary"

	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
)

// Entries own their bytes. The child may reuse its vectors on the next
// Call, but equal probe rows still expand to the same build rows until
// the join map changes.
type distinctProbeRows struct {
	slots [2 * colexec.DefaultBatchSize]uint16
	data  []byte
	width int
	used  int
}

func (index *distinctProbeRows) reset() {
	clear(index.slots[:])
	index.used = 0
}

func (ctr *container) duplicateProbeRow(group uint64, row int) bool {
	const budget = 224 << 10
	width := 8 // match group
	for _, vec := range ctr.leftBat.Vecs {
		if !vec.GetType().Oid.IsInteger() || !vec.GetGrouping().IsEmpty() {
			return false
		}
		width += 1 + vec.GetType().TypeSize()
	}
	// Reserve one scratch row even when the index is full.
	if width > budget/2 {
		return false
	}
	index := ctr.probeRows
	if index == nil || index.width != width {
		index = &distinctProbeRows{
			width: width,
			data:  make([]byte, min(budget, (colexec.DefaultBatchSize+1)*width)),
		}
		ctr.probeRows = index
	}

	// Integer types and column order are fixed by the scan schema.
	// Encode NULL explicitly, independent of any underlying vector data.
	key := index.data[index.used : index.used+width]
	binary.LittleEndian.PutUint64(key, group)
	pos := 8
	for _, vec := range ctr.leftBat.Vecs {
		end := pos + 1 + vec.GetType().TypeSize()
		if vec.IsNull(uint64(row)) {
			key[pos] = 0
			clear(key[pos+1 : end])
		} else {
			key[pos] = 1
			copy(key[pos+1:end], vec.GetRawBytesAt(row))
		}
		pos = end
	}
	return index.remember(xxhash.Sum64(key))
}

// Probe a bounded number of slots. Missing a duplicate is safe because
// UNION still compares the complete output. A hash alone is never proof.
func (index *distinctProbeRows) remember(hash uint64) bool {
	key := index.data[index.used : index.used+index.width]
	const maxProbes = 32
	home := hash % uint64(len(index.slots))
	for step := uint64(1); step <= maxProbes; step++ {
		slot := &index.slots[hash%uint64(len(index.slots))]
		if *slot == 0 {
			// Check for a hit before recycling a full index, so a repeating
			// working set that fits exactly can stay resident.
			if index.used+2*index.width > len(index.data) {
				index.reset()
				slot = &index.slots[home]
				copy(index.data, key)
			}
			index.used += index.width
			*slot = uint16(index.used / index.width)
			return false
		}
		end := int(*slot) * index.width
		if bytes.Equal(index.data[end-index.width:end], key) {
			return true
		}
		hash += step
	}
	return false
}
