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

package partitionservice

import (
	"context"
	"fmt"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

var (
	DisabledService = NewService(Config{}, nil)
)

type Service struct {
	cfg   Config
	store PartitionStorage
}

func NewService(
	cfg Config,
	store PartitionStorage,
) *Service {
	s := &Service{
		cfg:   cfg,
		store: store,
	}
	return s
}

func (s *Service) Create(
	ctx context.Context,
	tableID uint64,
	stmt *tree.CreateTable,
	txnOp client.TxnOperator,
) error {
	if s.cfg.Disable {
		return nil
	}

	def, err := s.store.GetTableDef(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}

	metadata, err := s.getMetadata(
		def,
		stmt.PartitionOption,
	)
	if err != nil {
		return err
	}

	if err = s.store.Create(ctx, def, stmt, metadata, txnOp); err != nil {
		return err
	}
	if txnOp != nil {
		txnOp.Set(fmt.Sprintf(createdPartitionKey, tableID), true)
	}
	return nil
}

// The parent is visible to CREATE itself before its children exist. Publish
// readiness only after the last child and index have been installed. Physical
// IDs are unique, and tableOps controls visibility after statement rollback.
const createdPartitionKey = "partitionservice.created.%d"

func PartitionCreated(op client.TxnOperator, id uint64) bool {
	_, ok := op.Get(fmt.Sprintf(createdPartitionKey, id))
	return ok
}

const alteringPartitionKey = "partitionservice.altering.%d"

// MarkPartitionAlterInProgress spans the parent ALTER and every child replay.
// A nested scope must leave the enclosing scope's marker in place.
func MarkPartitionAlterInProgress(op client.TxnOperator, id uint64) func() {
	key := fmt.Sprintf(alteringPartitionKey, id)
	if _, active := op.Get(key); active {
		return func() {}
	}
	op.Set(key, true)
	return func() { op.Delete(key) }
}

func PartitionAlterInProgress(op client.TxnOperator, id uint64) bool {
	_, active := op.Get(fmt.Sprintf(alteringPartitionKey, id))
	return active
}

func (s *Service) Redefine(
	ctx context.Context,
	tableID uint64,
	stmt *tree.PartitionOption,
	txnOp client.TxnOperator,
) error {
	_, ok, err := s.store.GetMetadata(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}
	if !ok {
		return moerr.NewInternalError(ctx, fmt.Sprintf("table %d is not partitioned", tableID))
	}

	return s.store.Redefine(ctx, tableID, stmt, txnOp)
}

func (s *Service) Rename(
	ctx context.Context,
	tableID uint64,
	oldName, newName string,
	txnOp client.TxnOperator,
) error {
	metadata, ok, err := s.store.GetMetadata(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}
	if !ok {
		return moerr.NewInternalError(ctx, fmt.Sprintf("table %d is not partitioned", tableID))
	}

	def, err := s.store.GetTableDef(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}

	return s.store.Rename(
		ctx,
		def,
		oldName,
		newName,
		metadata,
		txnOp,
	)
}

func (s *Service) AddPartitions(
	ctx context.Context,
	tableID uint64,
	partitions []*tree.Partition,
	partitionDefs []*plan.PartitionDef,
	txnOp client.TxnOperator,
) error {
	metadata, ok, err := s.store.GetMetadata(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}
	if !ok {
		return moerr.NewInternalError(ctx, fmt.Sprintf("table %d is not partitioned", tableID))
	}

	def, err := s.store.GetTableDef(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}

	if len(partitionDefs) != len(partitions) {
		return moerr.NewInternalError(ctx, "partition definition count mismatch")
	}
	values := make([]partition.Partition, 0, len(partitions))
	n := len(metadata.Partitions)
	for i, p := range partitions {
		values = append(values,
			partition.Partition{
				Name:               p.Name.String(),
				PartitionTableName: GetPartitionTableName(def.Name, p.Name.String()),
				Position:           uint32(i + n),
				ExprStr:            getExpr(p),
				Expr:               partitionDefs[i].Def,
			},
		)
	}

	return s.store.AddPartitions(
		ctx,
		def,
		metadata,
		values,
		txnOp,
	)
}

// ResolvePartitionNames returns a mask indexed by catalog order. Resolve the
// whole list before pruning or performing any DDL. Repeated SELECT names
// select a physical partition once.
func ResolvePartitionNames(ctx context.Context, metadata partition.PartitionMetadata, names []string) ([]bool, error) {
	positions := make(map[string]int, len(metadata.Partitions))
	for i, p := range metadata.Partitions {
		positions[sqlcompat.ToLower(p.Name)] = i
	}
	selected := make([]bool, len(metadata.Partitions))
	for _, name := range names {
		i, ok := positions[sqlcompat.ToLower(name)]
		if !ok {
			return nil, moerr.NewUnknownPartition(ctx, name, metadata.TableName)
		}
		selected[i] = true
	}
	return selected, nil
}

func (s *Service) DropPartitions(
	ctx context.Context,
	tableID uint64,
	partitions []string,
	partitionDefs []*plan.PartitionDef,
	txnOp client.TxnOperator,
) error {
	metadata, ok, err := s.store.GetMetadata(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}
	if !ok {
		return moerr.NewInternalError(ctx, fmt.Sprintf("table %d is not partitioned", tableID))
	}

	def, err := s.store.GetTableDef(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}

	switch metadata.Method {
	case partition.PartitionMethod_Hash,
		partition.PartitionMethod_Key,
		partition.PartitionMethod_LinearHash,
		partition.PartitionMethod_LinearKey:
		return moerr.NewErrOnlyOnRangeListPartition(ctx, "DROP")
	case partition.PartitionMethod_Range:
	case partition.PartitionMethod_List:
	}

	return s.store.DropPartitions(
		ctx,
		def,
		metadata,
		partitions,
		partitionDefs,
		txnOp,
	)
}

func (s *Service) TruncatePartitions(
	ctx context.Context,
	tableID uint64,
	partitions []string,
	txnOp client.TxnOperator,
) error {
	metadata, ok, err := s.store.GetMetadata(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}
	if !ok {
		return moerr.NewInternalError(ctx, fmt.Sprintf("table %d is not partitioned", tableID))
	}

	def, err := s.store.GetTableDef(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}

	metadata, err = WithDeclaredNames(ctx, metadata, def)
	if err != nil {
		return err
	}
	if len(partitions) == 0 {
		for _, p := range metadata.Partitions {
			partitions = append(partitions, p.Name)
		}
	}

	return s.store.TruncatePartitions(
		ctx,
		def,
		metadata,
		partitions,
		txnOp,
	)
}

func (s *Service) Delete(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) error {
	metadata, ok, err := s.store.GetMetadata(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	return s.store.Delete(
		ctx,
		metadata,
		txnOp,
	)
}

func (s *Service) GetPartitionMetadata(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) (partition.PartitionMetadata, error) {
	if s.cfg.Disable {
		return partition.PartitionMetadata{}, nil
	}

	return s.readMetadata(ctx, tableID, txnOp)
}

func (s *Service) Enabled() bool {
	return !s.cfg.Disable
}

func (s *Service) getMetadata(
	def *plan.TableDef,
	option *tree.PartitionOption,
) (partition.PartitionMetadata, error) {
	if option == nil || option.PartBy == nil {
		panic("BUG: partition option is nil")
	}
	if option.PartBy.IsSubPartition {
		return partition.PartitionMetadata{}, moerr.NewNotSupportedNoCtx("sub-partition is not supported")
	}

	method := option.PartBy.PType
	switch method.(type) {
	case *tree.HashType:
		return s.getMetadataByHashType(
			option,
			def,
		)
	case *tree.KeyType:
		return s.getMetadataByKeyType(
			option,
			def,
		)
	case *tree.RangeType:
		return s.getMetadataByRangeType(
			option,
			def,
		)
	case *tree.ListType:
		return s.getMetadataByListType(
			option,
			def,
		)
	default:
		panic("BUG: unsupported partition method")
	}

}

func (s *Service) readMetadata(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) (partition.PartitionMetadata, error) {
	// TODO: use cache
	metadata, ok, err := s.store.GetMetadata(
		ctx,
		tableID,
		txnOp,
	)
	if err != nil {
		return partition.PartitionMetadata{}, err
	}
	if !ok {
		return partition.PartitionMetadata{}, nil
	}
	return metadata, nil
}

func (s *Service) GetStorage() PartitionStorage {
	return s.store
}

func numberedPartitions(meta partition.PartitionMetadata, option *tree.PartitionOption, def *plan.TableDef) (partition.PartitionMetadata, error) {
	count := option.PartBy.Num
	if count == 0 {
		count = uint64(max(1, len(option.Partitions)))
	}
	if count > uint64(len(def.GetPartition().GetPartitionDefs())) || (len(option.Partitions) > 0 && uint64(len(option.Partitions)) != count) {
		return partition.PartitionMetadata{}, moerr.NewInvalidInputNoCtx("partition count does not match definitions")
	}
	seen := make(map[string]bool, count)
	for i, d := range def.Partition.PartitionDefs[:count] {
		name := fmt.Sprintf("p%d", i)
		if len(option.Partitions) > 0 {
			name = string(option.Partitions[i].Name)
		}
		key := sqlcompat.ToLower(name)
		if seen[key] {
			return partition.PartitionMetadata{}, moerr.NewSameNamePartition(context.Background(), name)
		}
		seen[key] = true
		meta.Partitions = append(meta.Partitions, partition.Partition{Name: name, PartitionTableName: GetPartitionTableName(def.Name, name), Position: uint32(i), Expr: d.Def})
	}
	return meta, nil
}

// WithDeclaredNames recovers names for legacy HASH/KEY catalogs that stored
// p0..pN regardless of the declaration. Only the logical names change. Keep
// the original child IDs, physical names and immutable cache entry intact.
func WithDeclaredNames(ctx context.Context, meta partition.PartitionMetadata, def *plan.TableDef) (partition.PartitionMetadata, error) {
	switch meta.Method {
	case partition.PartitionMethod_Hash, partition.PartitionMethod_Key, partition.PartitionMethod_LinearHash, partition.PartitionMethod_LinearKey:
	default:
		return meta, nil
	}
	for i, p := range meta.Partitions {
		if p.Name != fmt.Sprintf("p%d", i) {
			return meta, nil
		}
	}
	if def.GetCreatesql() == "" {
		return meta, nil
	}
	create, err := parsers.ParsePartitionCreate(ctx, def, 1, "PIPES_AS_CONCAT")
	if err != nil {
		return meta, err
	}
	defer create.Free()
	opt := create.PartitionOption
	if opt == nil || len(opt.Partitions) == 0 {
		return meta, nil
	}
	if len(opt.Partitions) != len(meta.Partitions) {
		return meta, moerr.NewInvalidInput(ctx, "ambiguous historical partition count")
	}
	meta.Partitions = slices.Clone(meta.Partitions)
	seen := make(map[string]bool, len(meta.Partitions))
	for i, p := range opt.Partitions {
		name := string(p.Name)
		key := sqlcompat.ToLower(name)
		if seen[key] {
			return meta, moerr.NewSameNamePartition(ctx, name)
		}
		seen[key] = true
		meta.Partitions[i].Name = name
	}
	return meta, nil
}

func (s *Service) getManualPartitions(
	option *tree.PartitionOption,
	def *plan.TableDef,
	partitionDesc string,
	method partition.PartitionMethod,
	applyPartitionComment func(*tree.Partition) string,
) (partition.PartitionMetadata, error) {
	metadata := partition.PartitionMetadata{
		TableID:      def.TblId,
		TableName:    def.Name,
		DatabaseName: def.DbName,
		Method:       method,
		Description:  partitionDesc,
		Columns:      []string{partitionDesc},
	}

	for i, p := range option.Partitions {
		metadata.Partitions = append(
			metadata.Partitions,
			partition.Partition{
				Name:               p.Name.String(),
				PartitionTableName: GetPartitionTableName(def.Name, p.Name.String()),
				Position:           uint32(i),
				ExprStr:            applyPartitionComment(p),
				Expr:               def.Partition.PartitionDefs[i].Def,
			},
		)
	}
	return metadata, nil
}

func GetPartitionTableName(
	tableName string,
	partitionName string,
) string {
	return "%!%" + partitionName + "%!%" + tableName
}

func getExpr(p *tree.Partition) string {
	ctx := tree.NewFmtCtx(
		dialect.MYSQL,
		tree.WithQuoteIdentifier(),
		tree.WithSingleQuoteString(),
	)
	p.Values.Format(ctx)
	return ctx.String()
}
