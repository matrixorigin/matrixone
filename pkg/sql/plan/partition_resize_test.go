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

package plan

import (
	"strconv"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func TestBuildPartitionResizeSQL(t *testing.T) {
	const add = "add partition partitions "
	const coalesce = "coalesce partition "
	for _, tc := range []struct {
		name, action, method string
		delta, count         uint64
		errno                uint16
	}{
		{"hash", add, "hash (a) partitions 4", 2, 6, 0},
		{"implicit default", add, "hash (a)", 2, 3, 0},
		{"explicit hash list", add, "hash (a) (partition custom, partition p0)", 2, 4, 0},
		{"explicit key list", add, "key (a) (partition alpha, partition beta)", 2, 4, 0},
		{"explicit hash list collision", add, "hash (a) (partition custom, partition p2)", 2, 0, moerr.ER_SAME_NAME_PARTITION},
		{"explicit key list case-insensitive collision", add, "key (a) (partition custom, partition P3)", 2, 0, moerr.ER_SAME_NAME_PARTITION},
		{"key", add, "key (a) partitions 2", 1, 3, 0},
		{"linear hash", add, "linear hash (a) partitions 3", 2, 5, 0},
		{"linear key", add, "linear key (a) partitions 3", 2, 5, 0},
		{"zero", add, "hash (a) partitions 4", 0, 0, moerr.ER_ADD_PARTITION_NO_NEW_PARTITION},
		{"overflow", add, "hash (a) partitions 4", ^uint64(0), 0, moerr.ER_TOO_MANY_PARTITIONS_ERROR},
		{"limit", add, "hash (a) partitions 4", 8189, 0, moerr.ER_TOO_MANY_PARTITIONS_ERROR},
		{"range", add, "range (a) (partition p0 values less than (10))", 2, 0, moerr.ER_PARTITIONS_MUST_BE_DEFINED_ERROR},
		{"list", add, "list (a) (partition p0 values in (1))", 2, 0, moerr.ER_PARTITIONS_MUST_BE_DEFINED_ERROR},
		{"unpartitioned", add, "", 2, 0, moerr.ER_PARTITION_MGMT_ON_NONPARTITIONED},
		{"exact limit", add, "hash (a) partitions 4", 8188, 8192, 0},
		{"coalesce hash", coalesce, "hash (a) partitions 6", 2, 4, 0},
		{"coalesce key", coalesce, "key (a) partitions 2", 1, 1, 0},
		{"coalesce linear key", coalesce, "linear key (a) partitions 4", 2, 2, 0},
		{"coalesce linear hash", coalesce, "linear hash (a) partitions 4", 1, 3, 0},
		{"coalesce explicit", coalesce, "hash (a) (partition custom, partition p0)", 1, 1, 0},
		{"coalesce zero", coalesce, "hash (a) partitions 4", 0, 0, moerr.ER_COALESCE_PARTITION_NO_PARTITION},
		{"coalesce all", coalesce, "key (a) partitions 4", 4, 0, moerr.ER_DROP_LAST_PARTITION},
		{"coalesce overflow", coalesce, "hash (a) partitions 2", ^uint64(0), 0, moerr.ER_DROP_LAST_PARTITION},
		{"coalesce range", coalesce, "range (a) (partition p0 values less than (10))", 1, 0, moerr.ER_COALESCE_ONLY_ON_HASH_PARTITION},
		{"coalesce list", coalesce, "list (a) (partition p0 values in (1))", 1, 0, moerr.ER_COALESCE_ONLY_ON_HASH_PARTITION},
		{"coalesce unpartitioned", coalesce, "", 1, 0, moerr.ER_PARTITION_MGMT_ON_NONPARTITIONED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			create := "create table t1 (a int)"
			if tc.method != "" {
				create += " partition by " + tc.method
			}
			ctx := newTestCompiler(t, false)
			ctx.objects["t1"] = &plan.ObjectRef{ObjName: "t1"}
			ctx.tables["t1"] = &plan.TableDef{Name: "t1", Createsql: create}
			sql := "alter table t1 " + tc.action + strconv.FormatUint(tc.delta, 10)
			alter, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer alter.Free()
			built, err := BuildPlan(ctx, alter, false, nil)
			if tc.errno != 0 {
				var sqlErr *moerr.Error
				require.ErrorAs(t, err, &sqlErr)
				require.Equal(t, tc.errno, sqlErr.MySQLCode())
				require.Equal(t, "HY000", sqlErr.SqlState())
				return
			}
			require.NoError(t, err)
			qry := built.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterPartitionType_RedefinePartitionTables, qry.AlterPartition.AlterType)
			repartition, err := parsers.ParseOne(t.Context(), dialect.MYSQL, qry.RawSQL, 1)
			require.NoError(t, err)
			defer repartition.Free()
			opt := repartition.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionRedefinePartitionClause)
			require.Equal(t, tc.count, opt.PartitionOption.PartBy.Num)
			require.Contains(t, tree.String(opt, dialect.MYSQL), strings.Split(tc.method, " (")[0])
			if strings.Contains(tc.method, "(partition ") {
				require.Len(t, opt.PartitionOption.Partitions, int(tc.count))
				require.Contains(t, tc.method, "(partition "+string(opt.PartitionOption.Partitions[0].Name)+",")
			}
		})
	}
}
