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

package plan

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestAlterCopyBackfillLiteral(t *testing.T) {
	for _, c := range []struct {
		typ    types.T
		widths []int32
		want   string
	}{
		{types.T_varbinary, []int32{1, 2, 8, 64, 255, 1024}, "''"},
		{types.T_year, []int32{0, 4}, "0"},
		{types.T_uuid, []int32{0, 16}, "'00000000-0000-0000-0000-000000000000'"},
		{types.T_timestamp, []int32{0}, "'0000-00-00 00:00:00'"},
		{types.T_int32, []int32{0}, "0"},
		{types.T_bool, []int32{0}, "0"},
		{types.T_decimal128, []int32{38}, "0"},
		{types.T_binary, []int32{8}, "''"},
		{types.T_varchar, []int32{64}, "''"},
		{types.T_date, []int32{0}, "'0001-01-01'"},
		{types.T_datetime, []int32{0}, "'0001-01-01 00:00:00'"},
		{types.T_json, []int32{0}, "'{}'"},
	} {
		for _, width := range c.widths {
			scales := []int32{0}
			if c.typ == types.T_timestamp {
				scales = []int32{0, 1, 2, 3, 4, 5, 6}
			}
			for _, scale := range scales {
				t.Run(fmt.Sprintf("%d/width=%d/scale=%d", c.typ, width, scale), func(t *testing.T) {
					col := &ColDef{Typ: pb.Type{Id: int32(c.typ), Width: width, Scale: scale}}
					require.Equal(t, c.want, buildNotNullColumnVal(col))
				})
			}
		}
	}
}
