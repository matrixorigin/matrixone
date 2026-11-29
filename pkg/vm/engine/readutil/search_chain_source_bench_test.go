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

package readutil_test

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

// searchChainSource deletes every row that is a multiple of every. It models
// a committed in-memory tombstone list for the block, sorted rowids, applied
// through the production readutil.FastApplyDeletesByRowIds.
type searchChainSource struct {
	engine.DataSource
	every  int
	bid    objectio.Blockid
	rowids []objectio.Rowid
}

func newSearchChainSource(every int) *searchChainSource {
	return &searchChainSource{every: every}
}

func (s *searchChainSource) GetTombstones(context.Context, *objectio.Blockid) (objectio.Bitmap, error) {
	return objectio.Bitmap{}, nil
}

func (s *searchChainSource) ApplyTombstones(
	_ context.Context, bid *objectio.Blockid, rows *bitmap.Bitmap, _ engine.TombstoneApplyPolicy,
) error {
	if s.every <= 0 {
		return nil
	}
	if s.rowids == nil || s.bid != *bid {
		s.bid, s.rowids = *bid, s.rowids[:0]
		for row := 0; row < searchChainRows; row += s.every {
			s.rowids = append(s.rowids, objectio.NewRowid(bid, uint32(row)))
		}
	}
	readutil.FastApplyDeletesByRowIds(bid, rows, nil, s.rowids, true)
	return nil
}
