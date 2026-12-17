// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestHiveRuntimeFilterAdmission(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		join                         planpb.Node_JoinType
		right, nonPartition, allowed bool
	}{
		{"inner", planpb.Node_INNER, false, false, true},
		{"semi", planpb.Node_SEMI, false, false, true},
		{"right semi", planpb.Node_SEMI, true, false, false},
		{"outer", planpb.Node_OUTER, false, false, false},
		{"left", planpb.Node_LEFT, false, false, false},
		{"anti", planpb.Node_ANTI, false, false, false},
		{"normal payload", planpb.Node_INNER, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newRuntimeFilterSingleTestBuilder(t, tc.right)
			scan, join := b.qry.Nodes[0], b.qry.Nodes[2]
			scan.NodeType = planpb.Node_EXTERNAL_SCAN
			scan.TableDef.Createsql = `{"HivePartitioning":true,"HivePartitionCols":["id"]}`
			if tc.nonPartition {
				scan.TableDef.Createsql = `{"HivePartitioning":true,"HivePartitionCols":["p"]}`
			}
			join.JoinType = tc.join
			b.generateNodeRuntimeFilter(2, 0)
			require.Equal(t, tc.allowed, len(scan.RuntimeFilterProbeList) > 0)
			require.Equal(t, tc.allowed, len(join.RuntimeFilterBuildList) > 0)
			if tc.allowed {
				require.Equal(t, []int32{join.RuntimeFilterBuildList[0].Tag}, HivePartitionRuntimeFilterTags(b.qry))
				scan.TableDef.Createsql = "{}"
				require.Empty(t, HivePartitionRuntimeFilterTags(b.qry), "ordinary external scan")
				scan.TableDef.Createsql = `{"HivePartitioning":true,"HivePartitionCols":["id"]}`
				scan.RuntimeFilterProbeList[0].MustApply = true
				require.Empty(t, HivePartitionRuntimeFilterTags(b.qry), "required filter")
				scan.RuntimeFilterProbeList[0].MustApply = false
				join.RuntimeFilterBuildList[0].ScalarPredicate = true
				require.Empty(t, HivePartitionRuntimeFilterTags(b.qry), "semantic scalar publisher")
				join.RuntimeFilterBuildList[0].ScalarPredicate = false
			}
			tags, _ := DeepOrdinaryRuntimeFilterTags(b.qry)
			require.Empty(t, tags)
		})
	}
}

func TestHiveRuntimeFilterTemporalAdmission(t *testing.T) {
	for _, tc := range []struct {
		oid     types.T
		allowed bool
	}{
		{types.T_date, true},
		{types.T_datetime, false},
		{types.T_timestamp, false},
		{types.T_time, false},
		{types.T_year, false},
	} {
		t.Run(tc.oid.String(), func(t *testing.T) {
			b := newRuntimeFilterSingleTestBuilder(t, false)
			scan, build, join := b.qry.Nodes[0], b.qry.Nodes[1], b.qry.Nodes[2]
			scan.NodeType = planpb.Node_EXTERNAL_SCAN
			scan.TableDef.Createsql = `{"HivePartitioning":true,"HivePartitionCols":["id"]}`
			typ := planpb.Type{Id: int32(tc.oid), NotNullable: true}
			scan.TableDef.Cols[0].Typ, build.TableDef.Cols[0].Typ = typ, typ
			join.JoinType = planpb.Node_INNER
			join.OnList[0] = makeRuntimeFilterTestEq(typ, 1, 2, 0, 0)

			b.generateNodeRuntimeFilter(2, 0)
			require.Equal(t, tc.allowed, len(scan.RuntimeFilterProbeList) > 0)
			require.Equal(t, tc.allowed, len(join.RuntimeFilterBuildList) > 0)
		})
	}
}
