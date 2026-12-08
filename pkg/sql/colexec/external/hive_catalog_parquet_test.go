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

package external

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/require"
)

func TestHiveCatalogPartitionDescriptor(t *testing.T) {
	proc := testutil.NewProc(t)
	p := &ExternalParam{}
	p.Extern = &tree.ExternParam{}
	p.Extern.HiveTable = &tree.HiveTableRef{}
	p.Extern.HivePartitioning = true
	p.Extern.HivePartitionCols = []string{"year"}
	p.Extern.HivePartitionColTypes = []tree.HivePartColType{{Id: int32(types.T_int32), NullAbility: true}}
	p.Fileparam = &ExFileparam{Filepath: "/year=1990/data"}
	require.Error(t, p.refreshPartitionValues(proc))
	v := "2000"
	p.Extern.HiveFiles = &tree.HiveScanFiles{FilePartition: map[string]int{p.Fileparam.Filepath: 0, "/custom": 1}, Values: [][]*string{{&v}, {nil}}}
	require.NoError(t, p.refreshPartitionValues(proc))
	require.Equal(t, "2000", p.currentPartValues["year"])
	p.Fileparam.Filepath = "/custom"
	require.NoError(t, p.refreshPartitionValues(proc))
	require.Equal(t, HiveDefaultPartition, p.currentPartValues["year"])
	p.Fileparam.Filepath = "/year=2030/unregistered"
	require.Error(t, p.refreshPartitionValues(proc))
	p.Fileparam.Filepath = "/year=1990/data"
	v = "bad"
	require.Error(t, p.refreshPartitionValues(proc))
}

func TestHiveCatalogParquetTypeMapping(t *testing.T) {
	for _, tc := range []struct {
		hive   string
		column parquet.Node
		want   bool
	}{
		{"int", parquet.Leaf(parquet.Int32Type), true},
		{"int", parquet.Date(), false},
		{"int", parquet.Uint(32), false},
		{"tinyint", parquet.Int(8), true},
		{"smallint", parquet.Int(16), true},
		{"bigint", parquet.Int(64), true},
		{"string", parquet.String(), true},
		{"string", parquet.Leaf(parquet.ByteArrayType), false},
		{"date", parquet.Date(), true},
		{"date", parquet.Leaf(parquet.Int32Type), false},
		{"boolean", parquet.Leaf(parquet.BooleanType), true},
		{"float", parquet.Leaf(parquet.FloatType), true},
		{"double", parquet.Leaf(parquet.DoubleType), true},
	} {
		require.Equal(t, tc.want, compatibleHiveParquetType(tc.hive, tc.column.Type()), "%s / %s", tc.hive, tc.column)
	}
}
