// Copyright 2021-2024 Matrix Origin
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

package multi_update

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type partitionIndexTestService struct {
	partitionservice.PartitionService
	storage partitionIndexTestStorage
}

func (s partitionIndexTestService) GetStorage() partitionservice.PartitionStorage {
	return s.storage
}

type partitionIndexTestStorage struct {
	partitionservice.PartitionStorage
}

func (s partitionIndexTestStorage) GetMetadata(_ context.Context, tableID uint64, _ client.TxnOperator) (partition.PartitionMetadata, bool, error) {
	return partition.PartitionMetadata{
		TableID: tableID,
		Partitions: []partition.Partition{
			{PartitionID: 2},
		},
	}, true, nil
}

// Simulate a historical partition with UNIQUE before the regular index, as
// produced by the old ADD PARTITION replay. The projected key columns and
// the parent hidden tables still follow the parent's original order.
func TestPartitionDDLR8MultiUpdateIndexIdentity(t *testing.T) {
	for _, testCase := range []struct {
		name    string
		invalid string
	}{
		{name: "reordered"},
		{name: "missing-logical-index", invalid: "logical"},
		{name: "mismatched-key-parts", invalid: "parts"},
		{name: "ambiguous-logical-index", invalid: "ambiguous"},
		{name: "shared-backing-table", invalid: "shared"},
		{name: "wrong-role", invalid: "role"},
		{name: "wrong-prefix", invalid: "prefix"},
		{name: "wrong-direction", invalid: "direction"},
		{name: "wrong-locator", invalid: "locator"},
		{name: "wrong-include", invalid: "include"},
		{name: "missing-backing-table", invalid: "physical"},
		{name: "wrong-backing-owner", invalid: "owner"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			_, ctrl, proc := prepareTestCtx(t, false)
			t.Cleanup(proc.Free)
			proc.Base.PartitionService = partitionIndexTestService{}

			const (
				parentID      = uint64(1)
				partitionID   = uint64(2)
				parentRegular = uint64(11)
				parentUnique  = uint64(12)
				childRegular  = uint64(21)
				childUnique   = uint64(22)
			)
			parent := &plan.TableDef{TblId: parentID, Name: "parent", Indexes: []*plan.IndexDef{
				{IndexName: "k-0", IndexTableName: "parent_regular", TableExist: true, Parts: []string{"a", "id"}},
				{IndexName: "uk", IndexTableName: "parent_unique", TableExist: true, Unique: true, Parts: []string{"b", "id"}},
			}}
			child := &plan.TableDef{TblId: partitionID, Name: "part", Indexes: []*plan.IndexDef{
				{IndexName: "UK", IndexTableName: "child_unique", TableExist: true, Unique: true, Parts: []string{"b", "id"}},
				{IndexName: "k-0", IndexTableName: "child_regular", TableExist: true, Parts: []string{"a", "id"}},
			}}
			uniqueName := "child_unique"
			uniqueOwner := partitionID
			switch testCase.invalid {
			case "logical":
				child.Indexes = child.Indexes[1:]
			case "parts":
				child.Indexes[0].Parts = []string{"a", "id"}
			case "ambiguous":
				child.Indexes = append(child.Indexes, &plan.IndexDef{IndexName: "uk", IndexTableName: "another_unique", TableExist: true, Unique: true, Parts: []string{"b", "id"}})
			case "shared":
				child.Indexes[0].IndexTableName = "child_regular"
			case "role":
				child.Indexes[0].IndexAlgoTableType = "other"
			case "prefix":
				child.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"b:1"}`
			case "direction":
				child.Indexes[0].IndexAlgoParams = `{"key_part_order":"DA"}`
			case "locator":
				parent.Pkey = &plan.PrimaryKeyDef{PkeyColName: "id"}
				child.Pkey = &plan.PrimaryKeyDef{PkeyColName: "a"}
			case "include":
				child.Indexes[0].IndexAlgoParams = `{"include_columns":"a"}`
			case "physical":
				uniqueName = "unrelated_unique"
			case "owner":
				uniqueOwner = parentID
			}

			eng := mock_frontend.NewMockEngine(ctrl)
			parentRel := mock_frontend.NewMockRelation(ctrl)
			parentRel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{IndexTables: []uint64{parentRegular, parentUnique}}).AnyTimes()
			parentRel.EXPECT().GetTableDef(gomock.Any()).Return(parent).AnyTimes()
			eng.EXPECT().GetRelationById(gomock.Any(), gomock.Any(), parentID).Return("db", parent.Name, parentRel, nil)

			childRel := mock_frontend.NewMockRelation(ctrl)
			childRel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{IndexTables: []uint64{childUnique, childRegular}}).AnyTimes()
			childRel.EXPECT().GetTableDef(gomock.Any()).Return(child).AnyTimes()
			regularRel := mock_frontend.NewMockRelation(ctrl)
			regularRel.EXPECT().GetTableName().Return("child_regular").AnyTimes()
			regularRel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{FeatureFlag: features.IndexTable, ParentTableID: partitionID}).AnyTimes()
			uniqueRel := mock_frontend.NewMockRelation(ctrl)
			uniqueRel.EXPECT().GetTableName().Return(uniqueName).AnyTimes()
			uniqueRel.EXPECT().GetExtraInfo().Return(&api.SchemaExtra{FeatureFlag: features.IndexTable, ParentTableID: uniqueOwner}).AnyTimes()
			eng.EXPECT().GetRelationById(gomock.Any(), gomock.Any(), childRegular).Return("db", "child_regular", regularRel, nil)
			eng.EXPECT().GetRelationById(gomock.Any(), gomock.Any(), childUnique).Return("db", uniqueName, uniqueRel, nil)

			// Prepare installs the same logical contexts used by both local
			// writes and the S3 path, and initializes the partition cache.
			parentRegularDef := &plan.TableDef{TblId: parentRegular, Name: "parent_regular", FeatureFlag: features.IndexTable}
			parentUniqueDef := &plan.TableDef{TblId: parentUnique, Name: "parent_unique", FeatureFlag: features.IndexTable}
			db := mock_frontend.NewMockDatabase(ctrl)
			eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(db, nil).Times(3)
			for _, name := range []string{parent.Name, parentRegularDef.Name, parentUniqueDef.Name} {
				db.EXPECT().Relation(gomock.Any(), name, gomock.Any()).Return(mock_frontend.NewMockRelation(ctrl), nil)
			}
			raw := &MultiUpdate{Action: UpdateWriteTable, Engine: eng}
			for _, def := range []*plan.TableDef{parent, parentRegularDef, parentUniqueDef} {
				raw.MultiUpdateCtx = append(raw.MultiUpdateCtx, &MultiUpdateCtx{
					TableDef: def,
					ObjRef:   &plan.ObjectRef{SchemaName: "db", ObjName: def.Name},
				})
			}
			op := NewPartitionMultiUpdate(raw, parentID).(*PartitionMultiUpdate)
			require.NoError(t, op.Prepare(proc))

			got, err := op.getPartitionIndex(proc, parentRegular, partitionID, childRel)
			if testCase.invalid != "" {
				require.Error(t, err)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Same(t, regularRel, got)
			for _, expected := range []struct {
				id  uint64
				rel engine.Relation
			}{{parentUnique, uniqueRel}, {parentRegular, regularRel}} {
				got, err := op.getPartitionIndex(proc, expected.id, partitionID, childRel)
				require.NoError(t, err)
				require.Same(t, expected.rel, got)
			}
		})
	}
}
