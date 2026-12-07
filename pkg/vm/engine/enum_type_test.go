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

package engine

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestEnumColumnTypeCatalogRoundTrip(t *testing.T) {
	original := plan.Type{Id: int32(types.T_enum), Enumvalues: "2#3:a,b1:c", Charset: 1, EnumCollation: 2}
	defs := PlanColsToExeCols([]*plan.ColDef{{Name: "e", OriginName: "e", Typ: original}})
	attr := &defs[0].(*AttributeDef).Attr
	require.Equal(t, uint32(1), attr.Type.GetEnumEncoding())
	require.Equal(t, uint8(2), attr.Type.Charset)
	got := attr.PlanType("")
	require.Equal(t, original, got)
}
