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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// BloomSize sets the bloom filter of non-integer keys: Keys is the rows it is tested
// against, nonzero when one is allowed; Seed hashes the keys. Collectors of one build share it so their hashes merge.
type BloomSize struct {
	Keys uint64
	Seed uint64
}

// KeyCollector collects integer keys in a paged bitmap, and other keys in a bloom filter.
type KeyCollector struct {
	pages *docfilter.PagedBitmap
	bloom *docfilter.BloomKeys
	rows  uint64
}

// NewKeyCollector returns an empty collector of keyType keys whose memory is reserved
// with admission; non-integer keys need bloom.Keys nonzero and are hashed with bloom.Seed.
func NewKeyCollector(keyType types.T, bloom BloomSize, admission docfilter.MemoryAdmission) (*KeyCollector, error) {
	if docfilter.SupportsBitset(keyType.ToType()) {
		pages, err := docfilter.NewPagedBitmap(admission)
		if err != nil {
			return nil, err
		}
		return &KeyCollector{pages: pages}, nil
	}
	if bloom.Keys == 0 {
		return nil, moerr.NewInternalErrorNoCtxf("membership keys of type %s need a bloom size", keyType.String())
	}
	return &KeyCollector{bloom: docfilter.NewBloomKeys(bloom.Seed, bloom.Keys, admission)}, nil
}

// Add adds the non-NULL keys of a vector and counts its rows.
func (c *KeyCollector) Add(src *vector.Vector) error {
	c.rows += uint64(src.Length())
	if c.bloom != nil {
		return c.bloom.Add(src)
	}
	return c.pages.Add(src)
}

// Rows returns the rows of the vectors added, NULL keys included.
func (c *KeyCollector) Rows() uint64 {
	return c.rows
}

// Finish readies the keys for a merge, in the collector's own pipeline.
func (c *KeyCollector) Finish() error {
	if c.bloom != nil {
		return nil
	}
	return c.pages.Finish()
}

// Merge adds the keys of others to c and frees them.
func (c *KeyCollector) Merge(others []*KeyCollector) error {
	defer func() {
		for _, o := range others {
			o.Free()
		}
	}()
	for _, o := range others {
		c.rows += o.rows
	}
	if c.bloom != nil {
		blooms := make([]*docfilter.BloomKeys, len(others))
		for i, o := range others {
			if o.bloom == nil {
				return moerr.NewInternalErrorNoCtx("membership collectors of one build collect different key sets")
			}
			blooms[i], o.bloom = o.bloom, nil
		}
		return c.bloom.Merge(blooms...)
	}
	pages := make([]*docfilter.PagedBitmap, len(others))
	for i, o := range others {
		if o.pages == nil {
			return moerr.NewInternalErrorNoCtx("membership collectors of one build collect different key sets")
		}
		pages[i], o.pages = o.pages, nil
	}
	return c.pages.Merge(pages...)
}

// Build returns the membership of the keys and their number: exact for integer keys, a
// bloom filter otherwise, whose number counts duplicates. It is nil with no keys.
func (c *KeyCollector) Build(ctx context.Context, admission docfilter.MemoryAdmission) (docfilter.MembershipFilter, uint64, error) {
	if c.bloom == nil {
		return c.pages.Build(ctx, admission)
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	return c.bloom.Build()
}

// Free releases the keys.
func (c *KeyCollector) Free() {
	if c == nil {
		return
	}
	c.pages.Free()
	c.bloom.Free()
	c.pages, c.bloom = nil, nil
}
