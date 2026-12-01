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

package batch

import (
	"bytes"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

// DedupSorted drops, from batches sorted by column keyIdx within and across
// batches, every row whose key equals the one before it.
func DedupSorted(keyIdx int, batches []*Batch, mp *mpool.MPool) error {
	var dups bitmap.Bitmap
	dups.Init(mp)
	defer dups.Free()
	var last []byte // points into a batch already passed, whose kept rows stay put
	first := true
	for _, bat := range batches {
		keys := bat.Vecs[keyIdx]
		if err := dups.InitWithSize(int64(keys.Length()), mp); err != nil {
			return err
		}
		for row := 0; row < keys.Length(); row++ {
			key := keys.GetRawBytesAt(row)
			if !first && bytes.Equal(key, last) {
				dups.Add(uint64(row))
			} else {
				first, last = false, key
			}
		}
		if !dups.IsEmpty() {
			if err := bat.ShrinkByMask(&dups, true, 0, mp); err != nil {
				return err
			}
		}
	}
	return nil
}
