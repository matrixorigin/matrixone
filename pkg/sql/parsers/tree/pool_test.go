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

func TestTableOptionOwnerReset(t *testing.T) {
	// Keep the owners local so we can inspect them after reset without
	// assuming that sync.Pool returns the object most recently freed.
	persistent := NewTableOptionStatsPersistent()
	persistent.Default = true
	recalc := NewTableOptionStatsAutoRecalc()
	recalc.Value = 1
	pages := NewTableOptionStatsSamplePages()
	pages.Value = 32
	create := CreateTable{Options: []TableOption{
		NewTableOptionEngineAttr("{}"), NewTTableOptionSecondaryEngineAttr("{}"),
		NewTableOptionAUTOEXTEND_SIZE(64), NewTableOptionAvgRowLength(256),
		NewTableOptionChecksum(1), NewTableOptionCompression("zlib"),
		NewTableOptionKeyBlockSize(8), NewTableOptionDelayKeyWrite(1),
		persistent, recalc, pages,
	}}
	create.reset()
	require.Zero(t, create)

	pack := NewTableOptionPackKeys()
	pack.Default = true
	alter := AlterTable{Options: AlterTableOptions{
		pack, NewTableOptionInsertMethod("LAST"),
		NewTableOptionUnion(TableNames{NewTableName("src", ObjectNamePrefix{}, nil)}),
	}}
	alter.reset()
	require.Zero(t, alter)

	sub := SubPartition{Name: "sp0", Options: []TableOption{
		NewTableOptionMinRows(10), NewTableOptionMaxRows(100),
		NewTableOptionTablespace("ts0", ""), NewTableOptionDataDirectory("data"),
		NewTableOptionIndexDirectory("idx"),
	}}
	sub.reset()
	require.Zero(t, sub)
}
