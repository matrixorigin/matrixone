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

package membershipcollect

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// keyChunkRows bounds the rows of one collected key vector.
const keyChunkRows = 1 << 20

// KeyCollector collects integer keys: in a paged bitmap until the pages would exceed
// 8 bytes per key added, then as key vectors.
type KeyCollector struct {
	mp    *mpool.MPool
	pages *docfilter.PagedBitmap
	keys  []*vector.Vector
	// union appends a vector of type unionOid to the last key vector.
	unionOid types.T
	union    func(v, w *vector.Vector) error
}

// NewKeyCollector returns an empty collector whose pages are reserved with admission
// and whose key vectors are allocated from mp.
func NewKeyCollector(mp *mpool.MPool, admission docfilter.MemoryAdmission) (*KeyCollector, error) {
	pages, err := docfilter.NewPagedBitmap(admission)
	if err != nil {
		return nil, err
	}
	return &KeyCollector{mp: mp, pages: pages}, nil
}

// Add adds the non-NULL keys of an integer vector.
func (c *KeyCollector) Add(src *vector.Vector) error {
	from := 0
	if c.pages != nil {
		sparse, err := c.pages.Add(src)
		if err != nil || !sparse {
			return err
		}
		from = c.pages.StopRow()
		if err := c.pagesToKeys(); err != nil {
			return err
		}
	}
	return c.appendKeys(src, from)
}

// pagesToKeys moves the keys of the pages into key vectors.
func (c *KeyCollector) pagesToKeys() error {
	keys, free, err := c.pages.Keys()
	c.pages.Free()
	c.pages = nil
	if err != nil {
		return err
	}
	defer free()
	return c.appendKeys(keys, 0)
}

// appendKeys appends the rows of src from row from on.
func (c *KeyCollector) appendKeys(src *vector.Vector, from int) error {
	rows := src.Length() - from
	n := len(c.keys)
	if n == 0 || c.keys[n-1].Length()+rows > keyChunkRows ||
		c.keys[n-1].GetType().Oid != src.GetType().Oid {
		c.keys = append(c.keys, vector.NewVec(*src.GetType(), c.mp))
	}
	last := c.keys[len(c.keys)-1]
	if from > 0 {
		return last.UnionBatch(src, int64(from), rows, nil, c.mp)
	}
	if c.union == nil || c.unionOid != src.GetType().Oid {
		c.union, c.unionOid = vector.GetUnionAllFunction(*src.GetType(), c.mp), src.GetType().Oid
	}
	return c.union(last, src)
}

// Merge adds the keys of others to c and frees them: their pages are ORed into c's
// when every collector still holds pages, else every collector's keys become key vectors.
func (c *KeyCollector) Merge(others []*KeyCollector) error {
	defer func() {
		for _, o := range others {
			o.Free()
		}
	}()
	paged := c.pages != nil
	for _, o := range others {
		paged = paged && o.pages != nil
	}
	if paged {
		for _, o := range others {
			pages := o.pages
			o.pages = nil
			if err := c.pages.Merge(pages); err != nil {
				return err
			}
		}
		return nil
	}
	for _, o := range append([]*KeyCollector{c}, others...) {
		if o.pages != nil {
			if err := o.pagesToKeys(); err != nil {
				return err
			}
		}
	}
	for _, o := range others {
		for _, v := range o.keys {
			if err := c.appendKeys(v, 0); err != nil {
				return err
			}
		}
	}
	return nil
}

// Build returns the exact membership of the keys and their number; it is nil with no
// keys.
func (c *KeyCollector) Build(ctx context.Context, admission docfilter.MemoryAdmission) (docfilter.MembershipFilter, uint64, error) {
	if c.pages != nil {
		return c.pages.Build(ctx, admission)
	}
	if len(c.keys) == 0 {
		return nil, 0, nil
	}
	filter, err := docfilter.NewForCVectors(ctx, c.keys, 0, admission)
	if err != nil {
		return nil, 0, err
	}
	card, err := docfilter.ExactKeyCount(filter)
	if err != nil {
		filter.Free()
		return nil, 0, err
	}
	return filter, card, nil
}

// Free releases the pages and the key vectors.
func (c *KeyCollector) Free() {
	if c == nil {
		return
	}
	c.pages.Free()
	c.pages = nil
	for _, v := range c.keys {
		v.Free(c.mp)
	}
	c.keys = nil
}
