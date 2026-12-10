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
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// KeyCollector collects integer keys in a paged bitmap.
type KeyCollector struct {
	pages *docfilter.PagedBitmap
}

// NewKeyCollector returns an empty collector whose memory is reserved with admission.
func NewKeyCollector(admission docfilter.MemoryAdmission) (*KeyCollector, error) {
	pages, err := docfilter.NewPagedBitmap(admission)
	if err != nil {
		return nil, err
	}
	return &KeyCollector{pages: pages}, nil
}

// Add adds the non-NULL keys of an integer vector.
func (c *KeyCollector) Add(src *vector.Vector) error {
	return c.pages.Add(src)
}

// Finish readies the keys for a merge, in the collector's own pipeline.
func (c *KeyCollector) Finish() error {
	return c.pages.Finish()
}

// Merge adds the keys of others to c and frees them.
func (c *KeyCollector) Merge(others []*KeyCollector) error {
	defer func() {
		for _, o := range others {
			o.Free()
		}
	}()
	pages := make([]*docfilter.PagedBitmap, len(others))
	for i, o := range others {
		pages[i], o.pages = o.pages, nil
	}
	return c.pages.Merge(pages...)
}

// Build returns the exact membership of the keys and their number; it is nil with no
// keys.
func (c *KeyCollector) Build(ctx context.Context, admission docfilter.MemoryAdmission) (docfilter.MembershipFilter, uint64, error) {
	return c.pages.Build(ctx, admission)
}

// Free releases the keys.
func (c *KeyCollector) Free() {
	if c == nil {
		return
	}
	c.pages.Free()
	c.pages = nil
}
