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

package jobs

import (
	"math"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/stretchr/testify/require"
)

func TestMergeObjectsPrepareNewWriterSequenceWrap(t *testing.T) {
	dataSchema := catalog.MockSchema(1, 0)
	for _, tc := range []struct {
		name        string
		schema      *catalog.Schema
		isTombstone bool
	}{
		{name: "data", schema: dataSchema},
		{name: "tombstone", schema: catalog.GetTombstoneSchema(dataSchema), isTombstone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := &mergeObjectsTask{
				rt:          &dbutils.Runtime{}, // Preparing a writer does not access storage.
				schema:      tc.schema,
				isTombstone: tc.isTombstone,
				segmentID:   objectio.NewSegmentid(),
			}

			var writerNames []string
			for i, wantNum := range []uint16{0, math.MaxUint16, 0, 1} {
				if i == 1 {
					// Keep the first real name so a wrap in the same segment collides.
					task.num = math.MaxUint16
				}
				name := task.PrepareNewWriter().GetName()
				require.Equal(t, wantNum, name.Num(), "writer %d sequence", i)
				require.NotContains(t, writerNames, name.String(), "writer %d reused an output name", i)
				writerNames = append(writerNames, name.String())
				require.Equal(t, writerNames, task.createdOutputNames, "writer %d cleanup registration", i)
			}
		})
	}
}
