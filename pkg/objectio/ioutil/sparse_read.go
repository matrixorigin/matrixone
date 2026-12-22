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

package ioutil

import (
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

type sparseBlockRead struct {
	context.Context
	projection *objectio.SparseDataProjection
	location   objectio.Location
}

// WithSparseBlockRead scopes the projection to the data block selected by
// the reader. The existing metadata load supplies the physical evidence.
func WithSparseBlockRead(ctx context.Context, projection *objectio.SparseDataProjection, location objectio.Location) context.Context {
	return sparseBlockRead{Context: ctx, projection: projection, location: location}
}

func sparseBlockReadPolicy(
	ctx context.Context,
	loc objectio.Location,
	columns []uint16,
	meta objectio.ObjectMeta,
	policy fileservice.Policy,
) fileservice.Policy {
	hint, ok := ctx.(sparseBlockRead)
	if !ok || !bytes.Equal(loc, hint.location) {
		return policy
	}
	for _, seq := range columns {
		if _, ok := hint.projection.ReadColumns[seq]; !ok {
			return policy
		}
	}
	if hint.projection.IsSparse(meta, loc) {
		// Skipping whole files alone still lets the disk cache expand a read
		// to a prefetch window containing the omitted vector.
		policy |= fileservice.ExactColumnsRead
	}
	return policy
}
