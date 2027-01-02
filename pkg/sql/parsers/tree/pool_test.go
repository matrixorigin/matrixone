// Copyright 2021 - 2022 Matrix Origin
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

package tree

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/stretchr/testify/require"
)

func TestPooledDDLChildren(t *testing.T) {
	for range 2 {
		stmt := NewCreateTable()
		stmt.Defs = TableDefs{NewColumnTableDef(nil, nil, []ColumnAttribute{NewAttributeAutoRandom(5), NewAttributeNull(true)})}
		stmt.ClusterByOption = NewClusterByOption([]*UnresolvedName{{}})
		stmt.Options = []TableOption{NewTableOptionSecondaryEngineNull(), NewTableOptionEngine("innodb")}
		stmt.Free()

		cluster := reuse.Alloc[ClusterByOption](nil)
		empty := cluster.ColumnList == nil
		cluster.Free()
		require.True(t, empty)
		leaf := reuse.Alloc[AttributeAutoRandom](nil)
		length := leaf.BitLength
		leaf.Free()
		require.Zero(t, length)
	}
}
