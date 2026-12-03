// Copyright 2021 - 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package api

import (
	"context"
	"fmt"
	"strings"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

var (
	OpMethodName = map[OpCode]string{
		OpCode_OpPing:             "Ping",
		OpCode_OpFlush:            "Flush",
		OpCode_OpCheckpoint:       "Checkpoint",
		OpCode_OpInspect:          "Inspect",
		OpCode_OpAddFaultPoint:    "AddFaultPoint",
		OpCode_OpBackup:           "Backup",
		OpCode_OpTraceSpan:        "TraceSpan",
		OpCode_OpGlobalCheckpoint: "GlobalCheckpoint",
		OpCode_OpInterceptCommit:  "InterceptCommit",
		OpCode_OpCommitMerge:      "CommitMerge",
		OpCode_OpDiskDiskCleaner:  "DiskCleaner",
	}
)

func MustMarshalTblExtra(info *SchemaExtra) []byte {
	if info == nil {
		return []byte{}
	}
	data, err := info.Marshal()
	if err != nil {
		panic(err)
	}
	return data
}

func MustUnmarshalTblExtra(data []byte) *SchemaExtra {
	info := &SchemaExtra{}
	if len(data) == 0 {
		return info
	}
	if err := info.Unmarshal(data); err != nil {
		panic(err)
	}
	return info
}

func CloneExtra(info *SchemaExtra) *SchemaExtra {
	if info == nil {
		return nil
	}
	checks := make([]*plan.CheckDef, len(info.Checks))
	for i, check := range info.Checks {
		if check != nil {
			checks[i] = proto.Clone(check).(*plan.CheckDef)
		}
	}
	return &SchemaExtra{
		NextColSeqnum:     info.NextColSeqnum,
		DroppedAttrs:      append([]string{}, info.DroppedAttrs...),
		ColumnChanged:     info.ColumnChanged,
		OldName:           info.OldName,
		MinOsizeQuailifed: info.MinOsizeQuailifed,
		MaxObjOnerun:      info.MaxObjOnerun,
		MaxOsizeMergedObj: info.MaxOsizeMergedObj,
		Hints:             append([]MergeHint{}, info.Hints...),
		MinCnMergeSize:    info.MinCnMergeSize,
		BlockMaxRows:      info.BlockMaxRows,
		ObjectMaxBlocks:   info.ObjectMaxBlocks,
		FeatureFlag:       info.FeatureFlag,
		IndexTables:       append([]uint64{}, info.IndexTables...),
		ParentTableID:     info.ParentTableID,
		FromPublication:   info.FromPublication,
		AutoIncrOffset:    info.AutoIncrOffset,
		AutoIncrEpoch:     info.AutoIncrEpoch,
		AutoIdCache:       info.AutoIdCache,
		DefaultCharset:    info.DefaultCharset,
		CollationVersion:  info.CollationVersion,
		KeyFormat:         info.KeyFormat,
		XXX_unrecognized:  append([]byte(nil), info.XXX_unrecognized...),
		Checks:            checks,
	}
}

func NewUpdateAutoIncrementReq(did, tid, offset uint64, epoch uint32) *AlterTableReq {
	return &AlterTableReq{
		DbId:    did,
		TableId: tid,
		Kind:    AlterKind_UpdateAutoIncrement,
		Operation: &AlterTableReq_UpdateAutoIncrement{
			UpdateAutoIncrement: &AlterTableAutoIncrement{Offset: offset, Epoch: epoch},
		},
	}
}

func NewUpdateConstraintReq(did, tid uint64, cstr string) *AlterTableReq {
	return &AlterTableReq{
		DbId:    did,
		TableId: tid,
		Kind:    AlterKind_UpdateConstraint,
		Operation: &AlterTableReq_UpdateCstr{
			&AlterTableConstraint{Constraints: []byte(cstr)},
		},
	}
}

func NewUpdateCommentReq(did, tid uint64, comment string) *AlterTableReq {
	return &AlterTableReq{
		DbId:    did,
		TableId: tid,
		Kind:    AlterKind_UpdateComment,
		Operation: &AlterTableReq_UpdateComment{
			&AlterTableComment{Comment: comment},
		},
	}
}

func NewRenameTableReq(did, tid uint64, old, new string) *AlterTableReq {
	return &AlterTableReq{
		DbId:    did,
		TableId: tid,
		Kind:    AlterKind_RenameTable,
		Operation: &AlterTableReq_RenameTable{
			&AlterTableRenameTable{OldName: old, NewName: new},
		},
	}
}

func NewAddColumnReq(did, tid uint64, name string, typ plan.Type, insertAt int32) *AlterTableReq {
	return NewAddColumnDefReq(did, tid, &plan.ColDef{
		Name:       strings.ToLower(name),
		OriginName: name,
		Typ:        typ,
		Default:    &plan.Default{NullAbility: true},
	}, insertAt)
}

func NewAddColumnDefReq(did, tid uint64, column *plan.ColDef, insertAt int32) *AlterTableReq {
	return &AlterTableReq{
		DbId:    did,
		TableId: tid,
		Kind:    AlterKind_AddColumn,
		Operation: &AlterTableReq_AddColumn{
			&AlterTableAddColumn{Column: column, InsertPosition: insertAt},
		},
	}
}

// CloneSource identifies the source snapshot for an imported object. The TN
// checks the object against its own catalog before admitting a historical layout.
type CloneSource struct {
	DatabaseID uint64
	TableID    uint64
	Snapshot   timestamp.Timestamp
}

type cloneSourceKey struct{}

func WithCloneSource(ctx context.Context, source *CloneSource) context.Context {
	return context.WithValue(ctx, cloneSourceKey{}, source)
}

func GetCloneSource(ctx context.Context) *CloneSource {
	source, _ := ctx.Value(cloneSourceKey{}).(*CloneSource)
	return source
}

// Attr is carried after the object-stats column name in an INSERT entry.
func (s *CloneSource) Attr() string {
	return fmt.Sprintf("clone_source:%d:%d:%d:%d", s.DatabaseID, s.TableID, s.Snapshot.PhysicalTime, s.Snapshot.LogicalTime)
}

func ParseCloneSource(attr string) (*CloneSource, bool) {
	var source CloneSource
	_, err := fmt.Sscanf(attr, "clone_source:%d:%d:%d:%d", &source.DatabaseID, &source.TableID,
		&source.Snapshot.PhysicalTime, &source.Snapshot.LogicalTime)
	if err != nil || source.DatabaseID == 0 || source.TableID == 0 || source.Snapshot.IsEmpty() || source.Attr() != attr {
		return nil, false
	}
	return &source, true
}

func NewRemoveColumnReq(did, tid uint64, idx, seqnum uint32) *AlterTableReq {
	return &AlterTableReq{
		DbId:    did,
		TableId: tid,
		Kind:    AlterKind_DropColumn,
		Operation: &AlterTableReq_DropColumn{
			&AlterTableDropColumn{
				LogicalIdx:  idx,
				SequenceNum: seqnum,
			},
		},
	}
}

func NewRenameColumnReq(did, tid uint64, oldname, newname string, seqnum uint32) *AlterTableReq {
	return &AlterTableReq{
		DbId:    did,
		TableId: tid,
		Kind:    AlterKind_RenameColumn,
		Operation: &AlterTableReq_RenameCol{
			&AlterTableRenameCol{
				OldName:     oldname,
				NewName:     newname,
				SequenceNum: seqnum,
			},
		},
	}
}

func NewRenameColumnReqWithChecks(
	did, tid uint64,
	oldname, newname string,
	seqnum uint32,
	checks []*plan.CheckDef,
) *AlterTableReq {
	req := NewRenameColumnReq(did, tid, oldname, newname, seqnum)
	req.GetRenameCol().Checks = CloneExtra(&SchemaExtra{Checks: checks}).Checks
	return req
}

func NewReplaceDefReq(did, tid uint64, planDef *plan.TableDef) *AlterTableReq {
	return &AlterTableReq{
		DbId:    did,
		TableId: tid,
		Kind:    AlterKind_ReplaceDef,
		Operation: &AlterTableReq_ReplaceDef{
			&AlterTableReplaceDef{
				Def: planDef,
			},
		},
	}
}

func NewGuardedReplaceDefReq(
	did, tid uint64,
	expectedVersion uint32,
	preservedCreator uint32,
	preservedOwner uint32,
	preservedCreatedTime int64,
	planDef *plan.TableDef,
) *AlterTableReq {
	request := NewReplaceDefReq(did, tid, planDef)
	request.GetReplaceDef().ExpectedVersion = expectedVersion
	request.GetReplaceDef().CheckVersion = true
	request.GetReplaceDef().PreserveOwnership = true
	request.GetReplaceDef().PreservedCreator = preservedCreator
	request.GetReplaceDef().PreservedOwner = preservedOwner
	request.GetReplaceDef().PreservedCreatedTime = preservedCreatedTime
	return request
}

func (m *SyncLogTailReq) MarshalBinary() ([]byte, error) {
	return m.Marshal()
}

func (m *SyncLogTailReq) UnmarshalBinary(data []byte) error {
	return m.Unmarshal(data)
}

func (m *SyncLogTailResp) MarshalBinary() ([]byte, error) {
	return m.Marshal()
}

func (m *SyncLogTailResp) UnmarshalBinary(data []byte) error {
	return m.Unmarshal(data)
}

func (m *TNStringResponse) MarshalBinary() ([]byte, error) {
	return m.Marshal()
}

func (m *TNStringResponse) UnmarshalBinary(data []byte) error {
	return m.Unmarshal(data)
}

func (m *PrecommitWriteCmd) MarshalBinary() ([]byte, error) {
	return m.Marshal()
}

func (m *PrecommitWriteCmd) UnmarshalBinary(data []byte) error {
	return m.Unmarshal(data)
}

func (m *MergeCommitEntry) MarshalBinary() ([]byte, error) {
	return m.Marshal()
}

func (m *MergeCommitEntry) UnmarshalBinary(data []byte) error {
	return m.Unmarshal(data)
}

func (m *CheckpointResp) MarshalBinary() ([]byte, error) {
	return m.Marshal()
}

func (m *CheckpointResp) UnmarshalBinary(data []byte) error {
	return m.Unmarshal(data)
}

// To reduce memory consumption

type TransferMaps []TransferMap

// TransferMap is a dense slice indexed by the original row index within its source block.
// Entries where ObjIdx == NoTransfer are sentinel values meaning the row was deleted and
// has no transfer destination.  Valid ObjIdx values are always < NoTransfer because the
// number of output objects produced by a single merge is far below 255.
type TransferMap []TransferDestPos

// NoTransfer is the sentinel ObjIdx value that marks a deleted (non-transferred) row.
const NoTransfer = uint8(0xFF)

type TransferDestPos struct {
	ObjIdx uint8
	BlkIdx uint16
	RowIdx uint32
}
