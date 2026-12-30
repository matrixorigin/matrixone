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

package plan

import (
	"context"
	"encoding/hex"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/stretchr/testify/require"
)

type mixedBitPartitionMetadata struct {
	partitionservice.PartitionService
	data partition.PartitionMetadata
}

func (m *mixedBitPartitionMetadata) Enabled() bool { return true }
func (m *mixedBitPartitionMetadata) GetPartitionMetadata(context.Context, uint64, client.TxnOperator) (partition.PartitionMetadata, error) {
	return m.data, nil
}

func TestMixedBitAddPartitionPreservesPhysicalPrefix(t *testing.T) {
	ctx := newTestCompiler(t, false)
	const one = "create table ps(i bigint,v bit(64)) partition by range(length(serial(if(i=1,v,i)))) (partition p0 values less than (6))"
	const two = "create table ps(i bigint,v bit(64)) partition by range(length(serial(if(i=1,v,i)))) (partition p0 values less than (6), partition p1 values less than (30))"
	fresh := tableDumpDDLCreate(t, ctx, one)
	old := tableDumpDDLWithLegacyMixedBitInteger(t, ctx, one)
	freshTwo := tableDumpDDLCreate(t, ctx, two)
	oldTwo := tableDumpDDLWithLegacyMixedBitInteger(t, ctx, two)
	require.False(t, sameTableDumpBoundExpression(fresh.Partition.PartitionDefs[0].Def, old.Partition.PartitionDefs[0].Def))
	fresh.Createsql = one
	old.Createsql = one
	statement := mustParseStmt(t, ctx.GetContext(), "alter table ps add partition (partition p1 values less than (30))")
	defer statement.Free()
	clause := statement.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionAddPartitionClause)
	service := &mixedBitPartitionMetadata{}
	ctx.GetProcess().Base.PartitionService = service

	for _, tc := range []struct {
		existing, expected *pb.TableDef
	}{
		{fresh, freshTwo},
		{old, oldTwo},
	} {
		service.data.Partitions = []partition.Partition{{Name: "p0", Expr: tc.existing.Partition.PartitionDefs[0].Def}}
		added, err := constructAddedPartitionDefs(ctx, tc.existing, clause)
		require.NoError(t, err)
		require.Len(t, added, 1)
		require.True(t, sameTableDumpBoundExpression(tc.expected.Partition.PartitionDefs[1].Def, added[0].Def))
	}
	// This exact physical predicate came from a v4.2.9 (6c05e42)
	// CREATE TABLE of the same SQL. In addition to the old integer IF,
	// the producer's SERIAL result has older type metadata; the narrow
	// BIT replay cannot prove that entire predicate and must fail closed.
	wire, err := hex.DecodeString("0A02080A3AF0010A0920808080804042013C12D6010A0208173ACF010A0F2080808080C00F42066C656E67746812BB010A06083D20FFFF033AB0010A0F2080808080B021420673657269616C129C010A0208173A95010A0B2080808080900E4202696612310A02080A3A2B0A0342013D12180A0F0817204028FFFFFFFFFFFFFFFFFF012A0508011A0169120A0A04081710011202280112390A0208173A330A0D2080808080D002420463617374121A0A0F080B204028FFFFFFFFFFFFFFFFFF012A07080110011A017612060A0208175A0012180A0F0817204028FFFFFFFFFFFFFFFFFF012A0508011A0169120A0A040817100112022806")
	require.NoError(t, err)
	var released pb.Expr
	require.NoError(t, released.Unmarshal(wire))
	service.data.Partitions[0].Expr = &released
	_, err = constructAddedPartitionDefs(ctx, old, clause)
	require.ErrorContains(t, err, "cannot preserve existing partition predicates")

	// An unknown persisted predicate must not be mixed with either era.
	forged := DeepCopyExpr(service.data.Partitions[0].Expr)
	forged.Typ.Id = int32(types.T_int64)
	service.data.Partitions[0].Expr = forged
	_, err = constructAddedPartitionDefs(ctx, old, clause)
	require.ErrorContains(t, err, "cannot preserve existing partition predicates")
}

func TestMixedBitBetweenNullAddPartitionPreservesPhysicalPrefix(t *testing.T) {
	ctx := newTestCompiler(t, false)
	const one = "create table ps(j bigint,v bit(64)) partition by range(if(j between v and null,2,1)) (partition p0 values less than (2))"
	const two = "create table ps(j bigint,v bit(64)) partition by range(if(j between v and null,2,1)) (partition p0 values less than (2), partition p1 values less than (3))"
	fresh := tableDumpDDLCreate(t, ctx, one)
	old := tableDumpDDLWithLegacyMixedBitInteger(t, ctx, one)
	freshTwo := tableDumpDDLCreate(t, ctx, two)
	oldTwo := tableDumpDDLWithLegacyMixedBitInteger(t, ctx, two)
	require.False(t, sameTableDumpBoundExpression(fresh.Partition.PartitionDefs[0].Def, old.Partition.PartitionDefs[0].Def))

	statement := mustParseStmt(t, ctx.GetContext(), "alter table ps add partition (partition p1 values less than (3))")
	defer statement.Free()
	clause := statement.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionAddPartitionClause)
	service := &mixedBitPartitionMetadata{}
	ctx.GetProcess().Base.PartitionService = service
	for _, tc := range []struct {
		existing, expected *pb.TableDef
	}{{fresh, freshTwo}, {old, oldTwo}} {
		tc.existing.Createsql = one
		service.data.Partitions = []partition.Partition{{Name: "p0", Expr: tc.existing.Partition.PartitionDefs[0].Def}}
		added, err := constructAddedPartitionDefs(ctx, tc.existing, clause)
		require.NoError(t, err)
		require.Len(t, added, 1)
		require.True(t, sameTableDumpBoundExpression(tc.expected.Partition.PartitionDefs[1].Def, added[0].Def))
	}
}
