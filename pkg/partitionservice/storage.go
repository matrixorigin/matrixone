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
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

const (
	txnBasedMetadataCacheKey = "partitionservice.metadata.%d"
)

// Keep just one immutable layout per table. RC advances SnapshotTS on
// statement boundaries and lock retries without replacing the transaction.
type cachedLayout struct {
	snapshot timestamp.Timestamp
	metadata partition.PartitionMetadata
}

func InvalidatePartitionMetadata(op client.TxnOperator, id uint64) {
	op.Delete(fmt.Sprintf(txnBasedMetadataCacheKey, id))
}

// PartitionLayoutCurrent also guards combined parent and index delegates.
// DDL evicts the entry even when its transaction snapshot has not moved.
func PartitionLayoutCurrent(op client.TxnOperator, first *partition.Partition) bool {
	if first == nil {
		return false
	}
	v, ok := op.Get(fmt.Sprintf(txnBasedMetadataCacheKey, first.PrimaryTableID))
	if !ok {
		return false
	}
	layout := v.(*cachedLayout)
	return layout.snapshot.Equal(op.Txn().SnapshotTS) && len(layout.metadata.Partitions) > 0 && &layout.metadata.Partitions[0] == first
}

type storage struct {
	sid               string
	exec              executor.SQLExecutor
	eng               engine.Engine
	incr              incrservice.AutoIncrementService
	validateGenerated func(context.Context, *plan.TableDef, *tree.CreateTable) error
}

func (s *storage) autoIncrementService() incrservice.AutoIncrementService {
	if s.incr != nil {
		return s.incr
	}
	return incrservice.GetAutoIncrementService(s.sid)
}

func NewStorage(
	sid string,
	exec executor.SQLExecutor,
	eng engine.Engine,
	validateGenerated func(context.Context, *plan.TableDef, *tree.CreateTable) error,
) PartitionStorage {
	s := &storage{
		sid:               sid,
		exec:              exec,
		eng:               eng,
		validateGenerated: validateGenerated,
	}
	return s
}

func (s *storage) GetTableDef(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) (*plan.TableDef, error) {
	_, _, rel, err := s.eng.GetRelationById(
		ctx,
		txnOp,
		tableID,
	)
	if err != nil {
		return nil, err
	}
	return rel.GetTableDef(ctx), nil
}

func (s *storage) GetMetadata(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) (partition.PartitionMetadata, bool, error) {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return partition.PartitionMetadata{}, false, err
	}

	key := ""
	var snapshot timestamp.Timestamp

	opts := executor.Options{}.
		WithTxn(txnOp).
		WithDatabase(catalog.MO_CATALOG).
		WithAccountID(accountID)
	if txnOp != nil {
		key = fmt.Sprintf(txnBasedMetadataCacheKey, tableID)
		snapshot = txnOp.Txn().SnapshotTS
		if v, ok := txnOp.Get(key); ok {
			if layout := v.(*cachedLayout); layout.snapshot.Equal(snapshot) {
				return layout.metadata, true, nil
			}
		}
		opts = opts.WithDisableIncrStatement()
	}

	var metadata partition.PartitionMetadata
	var found bool
	err = s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			txn.Use(catalog.MO_CATALOG)
			res, err := txn.Exec(
				fmt.Sprintf(
					`
						select 		          
							table_name,    
							database_name,             
							partition_method,           
							partition_description,      
							partition_count         
						from %s
					 	where 
							table_id = %d
					`,
					catalog.MOPartitionMetadata,
					tableID,
				),
				executor.StatementOption{},
			)
			if err != nil {
				if strings.Contains(err.Error(), "does not exist") &&
					strings.Contains(err.Error(), catalog.MOPartitionMetadata) {
					return nil
				}

				return err
			}

			n := uint32(0)
			var readErr error
			res.ReadRows(
				func(
					rows int,
					cols []*vector.Vector,
				) bool {
					if rows == 0 {
						return true
					}
					if found || rows != 1 {
						readErr = moerr.NewInternalErrorf(ctx, "invalid partition metadata for table %d", tableID)
						return false
					}
					found = true
					for i := 0; i < rows; i++ {
						metadata.TableID = tableID
						metadata.TableName = executor.GetStringRows(cols[0])[i]
						metadata.DatabaseName = executor.GetStringRows(cols[1])[i]
						method, ok := partition.PartitionMethod_value[executor.GetStringRows(cols[2])[i]]
						if !ok {
							readErr = moerr.NewInternalErrorf(ctx, "invalid partition method for table %d", tableID)
							return false
						}
						metadata.Method = partition.PartitionMethod(method)
						metadata.Description = executor.GetStringRows(cols[3])[i]
						n = executor.GetFixedRows[uint32](cols[4])[i]
					}
					return true
				},
			)
			res.Close()

			if readErr != nil || !found {
				return readErr
			}

			res, err = txn.Exec(
				fmt.Sprintf(
					`
					select 
						partition_id              ,
						partition_table_name      ,
						partition_name            ,
						partition_ordinal_position,
						partition_expression_str  ,
						partition_expression
					from %s
					where 
						primary_table_id = %d
					order by 
						partition_ordinal_position
				`,
					catalog.MOPartitionTables,
					tableID,
				),
				executor.StatementOption{},
			)
			if err != nil {
				return err
			}

			res.ReadRows(
				func(
					rows int,
					cols []*vector.Vector,
				) bool {
					// Decode each result column once per batch, not once per child.
					tables, names := executor.GetStringRows(cols[1]), executor.GetStringRows(cols[2])
					bounds, expressions := executor.GetStringRows(cols[4]), executor.GetStringRows(cols[5])
					for i := 0; i < rows; i++ {
						v := []byte(expressions[i])
						expr := &plan.Expr{}
						if readErr = expr.Unmarshal(v); readErr != nil {
							return false
						}
						if executor.GetFixedRows[uint32](cols[3])[i] != uint32(len(metadata.Partitions)) {
							readErr = moerr.NewInternalErrorf(ctx, "invalid partition order for table %d", tableID)
							return false
						}
						metadata.Partitions = append(
							metadata.Partitions,
							partition.Partition{
								PartitionID:        executor.GetFixedRows[uint64](cols[0])[i],
								PrimaryTableID:     tableID,
								PartitionTableName: tables[i],
								Name:               names[i],
								Position:           executor.GetFixedRows[uint32](cols[3])[i],
								ExprStr:            bounds[i],
								Expr:               expr,
								ExprWithRowID:      getExprWithRowID(v),
							},
						)
					}
					return true
				},
			)
			res.Close()

			if readErr != nil {
				return readErr
			}
			if n == 0 && len(metadata.Partitions) == 0 {
				return verifyLegacyEmptyLayout(ctx, txn, accountID, metadata)
			}
			if n != uint32(len(metadata.Partitions)) {
				return moerr.NewInternalErrorf(ctx, "partition count mismatch for table %d: expected %d, got %d", tableID, n, len(metadata.Partitions))
			}
			return nil
		}, opts)
	if err != nil {
		return partition.PartitionMetadata{}, false, err
	}
	if found && txnOp != nil && snapshot.Equal(txnOp.Txn().SnapshotTS) {
		txnOp.Set(key, &cachedLayout{snapshot: snapshot, metadata: metadata})
	}
	return metadata, found, err
}

// Before omitted HASH/KEY counts defaulted to one, CREATE persisted a
// parent with no children. Permit that exact shape to open for DROP. No
// synthetic p0 is added: pruning still rejects every non-empty write.
func verifyLegacyEmptyLayout(ctx context.Context, txn executor.TxnExecutor, accountID uint32, meta partition.PartitionMetadata) error {
	invalid := moerr.NewInternalErrorf(ctx, "invalid empty partition layout for table %d", meta.TableID)
	switch meta.Method {
	case partition.PartitionMethod_Hash, partition.PartitionMethod_LinearHash,
		partition.PartitionMethod_Key, partition.PartitionMethod_LinearKey:
	default:
		return invalid
	}
	// Read the original declaration directly. Resolving the parent through
	// the engine here would recursively open the same partition layout.
	q := fmt.Sprintf(`select rel_createsql from mo_catalog.mo_tables
where account_id = %d and rel_id = %d and reldatabase = %s and relname = %s
and not exists (select 1 from mo_catalog.mo_tables where account_id = %d
and reldatabase = %s and relname = %s)`, accountID, meta.TableID, sqlquote.String(meta.DatabaseName),
		sqlquote.String(meta.TableName), accountID, sqlquote.String(meta.DatabaseName),
		sqlquote.String(GetPartitionTableName(meta.TableName, "p0")))
	res, err := txn.Exec(q, executor.StatementOption{})
	if err != nil {
		return err
	}
	defer res.Close()
	var ddl string
	var found bool
	var readErr error
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		if found || rows != 1 {
			readErr = invalid
			return false
		}
		found = true
		ddl = executor.GetStringRows(cols[0])[0]
		return true
	})
	if readErr != nil || !found || ddl == "" {
		return invalid
	}
	stmt, err := parsers.ParsePartitionCreate(ctx, &plan.TableDef{Createsql: ddl}, 1, "PIPES_AS_CONCAT")
	if err != nil {
		return err
	}
	defer stmt.Free()
	opt := stmt.PartitionOption
	if opt == nil || opt.PartBy == nil || opt.PartBy.Num != 0 || opt.SubPartBy != nil {
		return invalid
	}
	switch method := opt.PartBy.PType.(type) {
	case *tree.HashType:
		if (!method.Linear && meta.Method == partition.PartitionMethod_Hash) || (method.Linear && meta.Method == partition.PartitionMethod_LinearHash) {
			return verifyLegacyChildNames(txn, accountID, meta, opt.Partitions)
		}
	case *tree.KeyType:
		if (!method.Linear && meta.Method == partition.PartitionMethod_Key) || (method.Linear && meta.Method == partition.PartitionMethod_LinearKey) {
			return verifyLegacyChildNames(txn, accountID, meta, opt.Partitions)
		}
	}
	return invalid
}

// Old CREATE used only the explicit count, even with declared names.
// The parent lookup already excludes p0. Rule out both naming schemes
// for every remaining candidate before treating an empty layout as legacy.
func verifyLegacyChildNames(txn executor.TxnExecutor, accountID uint32, meta partition.PartitionMetadata, parts []*tree.Partition) error {
	var names []string
	for i, part := range parts {
		generated := fmt.Sprintf("p%d", i)
		if i > 0 {
			names = append(names, sqlquote.String(GetPartitionTableName(meta.TableName, generated)))
		}
		if name := string(part.Name); name != generated {
			names = append(names, sqlquote.String(GetPartitionTableName(meta.TableName, name)))
		}
	}
	if len(names) == 0 {
		return nil
	}
	q := fmt.Sprintf("select 1 from mo_catalog.mo_tables where account_id = %d and reldatabase = %s and relname in (%s) limit 1",
		accountID, sqlquote.String(meta.DatabaseName), strings.Join(names, ","))
	res, err := txn.Exec(q, executor.StatementOption{})
	if err != nil {
		return err
	}
	defer res.Close()
	res.ReadRows(func(rows int, _ []*vector.Vector) bool {
		if rows == 0 {
			return true
		}
		err = moerr.NewInternalErrorNoCtxf("unexpected physical partition for empty table %d", meta.TableID)
		return false
	})
	return err
}

func (s *storage) Create(
	ctx context.Context,
	def *plan.TableDef,
	stmt *tree.CreateTable,
	metadata partition.PartitionMetadata,
	txnOp client.TxnOperator,
) error {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	if err := s.inheritPartitionColumns(ctx, stmt, def); err != nil {
		return err
	}

	opts := executor.Options{}.
		WithTxn(txnOp).
		WithAccountID(accountID).
		WithAdjustTableExtraFunc(
			func(extra *api.SchemaExtra) error {
				extra.ParentTableID = def.TblId
				extra.FeatureFlag |= features.Partition
				return nil
			},
		)
	if txnOp != nil {
		InvalidatePartitionMetadata(txnOp, def.TblId)
		opts = opts.WithDisableIncrStatement()
	}

	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			err = s.createPartitionMetadata(
				metadata,
				txn,
			)
			if err != nil {
				return err
			}

			for _, p := range metadata.Partitions {
				err := s.createPartitionTable(
					def,
					stmt,
					metadata,
					p,
					txn,
				)
				if err != nil {
					return err
				}
			}
			return nil
		},
		opts,
	)
}

func (s *storage) Redefine(
	ctx context.Context,
	tableID uint64,
	options *tree.PartitionOption,
	txnOp client.TxnOperator,
) error {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	opts := executor.Options{}.
		WithTxn(txnOp).
		WithAccountID(accountID)
	if txnOp != nil {
		InvalidatePartitionMetadata(txnOp, tableID)
		opts = opts.WithDisableIncrStatement()
	}

	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) (retErr error) {
			var resetCleanup []uint64
			defer func() {
				if retErr == nil && ctx.Err() != nil {
					retErr = ctx.Err()
				}
				if retErr == nil || len(resetCleanup) == 0 {
					return
				}
				svc := s.autoIncrementService()
				if svc == nil {
					return
				}
				cleanupCtx := context.WithoutCancel(ctx)
				var cleanupErr error
				for _, id := range resetCleanup {
					cleanupErr = errors.Join(cleanupErr, svc.DiscardOffsetReset(cleanupCtx, id, txn.Txn()))
				}
				if cleanupErr != nil {
					if _, ok := retErr.(*moerr.Error); !ok {
						retErr = errors.Join(retErr, cleanupErr)
					}
				}
			}()

			_, _, source, err := s.eng.GetRelationById(ctx, txn.Txn(), tableID)
			if err != nil {
				return err
			}
			def := source.GetTableDef(ctx)
			replacement := executor.StatementOption{}.WithReplacementTable(source.GetTableIdentity())
			stmt, err := s.replayPartitionCreate(ctx, def, txn)
			if err != nil {
				return err
			}
			defer stmt.Free()
			tmp := uuid.NewString()
			originalPartitionOption := stmt.PartitionOption
			stmt.PartitionOption = options
			table := stmt.Table
			stmt.Table = *tree.NewTableName(
				tree.Identifier(tmp),
				table.ObjectNamePrefix,
				table.AtTsExpr,
			)
			sql := stmt.ReplaySQL()

			stmt.PartitionOption = originalPartitionOption

			// Resolve source AUTO_INCREMENT high-water marks before creating
			// or swapping the replacement table so an unresolved remote
			// reservation that would exhaust a narrow column fails before
			// touching the source table or creating temporary objects.
			autoIncrOffsets, err := s.prepareRedefineAutoIncrement(ctx, accountID, def, txn)
			if err != nil {
				return err
			}

			// 1. create a temporary table
			// Whole-table repartition rebuilds every index by copying base rows,
			// so upgrade legacy binary-prefix indexes to bytes_v1.
			stmt.InheritedLegacyBinaryPrefixIndexes = nil
			txn.Use(def.DbName)
			rs, err := txn.Exec(
				sql,
				partitionCreateOptions(stmt, replacement).WithPartitionIndexOrder(def.Indexes),
			)
			if err != nil {
				return err
			}
			rs.Close()

			// Repartitioning preserves every existing materialized value. Generated
			// expressions can depend on the original writer's session time zone.
			sql, copyOpts := repartitionCopyStatement(def, tmp)
			rs, err = txn.Exec(sql, copyOpts)
			if err != nil {
				return err
			}
			rs.Close()

			// Carry the source table's AUTO_INCREMENT high-water mark forward to
			// the replacement before dropping the source allocator.
			if len(autoIncrOffsets) > 0 {
				if tmpTableID, err := s.applyRedefineAutoIncrement(ctx, def, tmp, autoIncrOffsets, txn); err != nil {
					if tmpTableID != 0 {
						resetCleanup = append(resetCleanup, tmpTableID)
					}
					return err
				} else if tmpTableID != 0 {
					resetCleanup = append(resetCleanup, tmpTableID)
				}
			}

			// 3. drop old table
			sql = fmt.Sprintf("drop table `%s`", def.Name)
			rs, err = txn.Exec(
				sql,
				executor.StatementOption{},
			)
			if err != nil {
				return err
			}
			rs.Close()

			// 4. rename tmp to old table name
			sql = fmt.Sprintf("rename table `%s` to `%s`", tmp, def.Name)
			rs, err = txn.Exec(
				sql,
				executor.StatementOption{},
			)
			if err != nil {
				return err
			}
			rs.Close()

			return nil
		},
		opts,
	)
}

func (s *storage) prepareRedefineAutoIncrement(
	ctx context.Context,
	accountID uint32,
	def *plan.TableDef,
	txn executor.TxnExecutor,
) (map[string]uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sourceAutoCols := incrservice.GetUserAutoColumnFromDef(def)
	if len(sourceAutoCols) == 0 {
		return nil, nil
	}
	txnOp := txn.Txn()
	if txnOp == nil {
		return nil, moerr.NewInternalError(ctx, "missing transaction for partition AUTO_INCREMENT reconciliation")
	}
	if !engine.TxnSupportsAutoIncrEpochFence(txnOp) {
		return nil, moerr.NewNotSupported(
			ctx,
			"AUTO_INCREMENT allocator reset requires epoch fencing on every TN service",
		)
	}

	sourceNamesByName := make(map[string]string, len(sourceAutoCols))
	sourceNamesByIndex := make(map[int32]string, len(sourceAutoCols))
	for _, col := range sourceAutoCols {
		lower := sqlcompat.ToLower(col.ColName)
		sourceNamesByName[lower] = lower
		sourceNamesByIndex[int32(col.ColIndex)] = lower
	}

	offsetSQL := fmt.Sprintf(
		"select col_name, col_index, offset from %s.%s where table_id = %d",
		catalog.MO_CATALOG,
		catalog.MOAutoIncrTable,
		def.TblId,
	)
	sourceOffsets := make(map[string]uint64, len(sourceAutoCols))
	readSourceOffsets := func(res executor.Result) {
		defer res.Close()
		res.ReadRows(func(rows int, cols []*vector.Vector) bool {
			if rows == 0 || len(cols) < 3 {
				return true
			}
			colIndexes := vector.MustFixedColWithTypeCheck[int32](cols[1])
			offsets := vector.MustFixedColWithTypeCheck[uint64](cols[2])
			for i := 0; i < rows; i++ {
				var name string
				if !cols[0].IsNull(uint64(i)) {
					if mapped, ok := sourceNamesByName[sqlcompat.ToLower(cols[0].GetStringAt(i))]; ok {
						name = mapped
					}
				}
				if name == "" {
					name = sourceNamesByIndex[colIndexes[i]]
				}
				if name != "" {
					sourceOffsets[name] = max(sourceOffsets[name], offsets[i])
				}
			}
			return true
		})
	}

	res, err := txn.Exec(offsetSQL, executor.StatementOption{}.WithDisableLog())
	if err != nil {
		return nil, err
	}
	readSourceOffsets(res)

	// Read committed allocator offsets as well so ranges allocated in a separate
	// internal transaction during an open snapshot-isolation transaction are not
	// missed by the transaction's older snapshot.
	committedRes, err := s.exec.Exec(
		ctx,
		offsetSQL,
		executor.Options{}.
			WithDatabase(catalog.MO_CATALOG).
			WithAccountID(accountID).
			WithWaitCommittedLogApplied().
			WithStatementOption(executor.StatementOption{}.WithDisableLog()),
	)
	if err != nil {
		return nil, err
	}
	readSourceOffsets(committedRes)

	svc := s.autoIncrementService()
	if svc == nil {
		return nil, moerr.NewInternalError(ctx, "missing AUTO_INCREMENT service for partition redefinition")
	}

	resolved := make(map[string]uint64, len(sourceAutoCols))
	for _, col := range sourceAutoCols {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		colIdent := sqlquote.Ident(col.ColName)
		maxSQL := fmt.Sprintf(
			"select cast(coalesce(max(case when %s > 0 then %s else 0 end), 0) as unsigned) from %s",
			colIdent,
			colIdent,
			sqlquote.QualifiedIdent(def.DbName, def.Name),
		)
		maxRes, err := txn.Exec(maxSQL, executor.StatementOption{}.WithDisableLog())
		if err != nil {
			return nil, err
		}
		var sourceMax uint64
		func() {
			defer maxRes.Close()
			maxRes.ReadRows(func(rows int, cols []*vector.Vector) bool {
				if rows > 0 && len(cols) > 0 && !cols[0].IsNull(0) {
					sourceMax = executor.GetFixedRows[uint64](cols[0])[0]
				}
				return false
			})
		}()

		name := sqlcompat.ToLower(col.ColName)
		colType := types.T(def.Cols[col.ColIndex].Typ.Id)
		sourceOffset, authoritative := incrservice.ReclaimUnusedOffset(
			svc,
			def.TblId,
			def.GetAutoIncrEpoch(),
			col.ColName,
			int32(col.ColIndex),
			sourceOffsets[name],
			txnOp,
		)
		if limit, bounded := autoIncrTypeMax(colType); bounded && !authoritative && sourceOffset >= limit && sourceMax < limit {
			return nil, moerr.NewNotSupportedf(
				ctx,
				"cannot redefine partitions for table %q: unresolved AUTO_INCREMENT reservation on column %q would exhaust %s",
				def.Name,
				col.ColName,
				colType.String(),
			)
		}
		sourceOffset = clampAutoIncrSourceOffset(colType, sourceOffset)
		effectiveOffset := max(def.AutoIncrOffset, sourceMax, sourceOffset)
		if err := incrservice.ValidateAutoColumnOffset(ctx, colType, effectiveOffset); err != nil {
			return nil, err
		}
		resolved[name] = effectiveOffset
	}
	return resolved, nil
}

func (s *storage) applyRedefineAutoIncrement(
	ctx context.Context,
	def *plan.TableDef,
	tmpName string,
	resolved map[string]uint64,
	txn executor.TxnExecutor,
) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	txnOp := txn.Txn()
	if txnOp == nil {
		return 0, moerr.NewInternalError(ctx, "missing transaction for partition AUTO_INCREMENT reconciliation")
	}
	db, err := s.eng.Database(ctx, def.DbName, txnOp)
	if err != nil {
		return 0, err
	}
	tmpRel, err := db.Relation(ctx, tmpName, nil)
	if err != nil {
		return 0, err
	}
	tmpDef := tmpRel.GetTableDef(ctx)
	tmpAutoCols := incrservice.GetUserAutoColumnFromDef(tmpDef)
	if len(tmpAutoCols) == 0 {
		return 0, nil
	}
	tmpTableID := tmpRel.GetTableID(ctx)
	svc := s.autoIncrementService()
	if svc == nil {
		return 0, moerr.NewInternalError(ctx, "missing AUTO_INCREMENT service for partition redefinition")
	}

	var cleanupTableID uint64
	for _, col := range tmpAutoCols {
		if err := ctx.Err(); err != nil {
			return cleanupTableID, err
		}
		name := sqlcompat.ToLower(col.ColName)
		colType := types.T(tmpDef.Cols[col.ColIndex].Typ.Id)
		effectiveOffset := max(tmpDef.AutoIncrOffset, resolved[name])
		if err := incrservice.ValidateAutoColumnOffset(ctx, colType, effectiveOffset); err != nil {
			return cleanupTableID, err
		}
		cleanupTableID = tmpTableID
		if err := svc.SetOffset(ctx, tmpTableID, col.ColName, effectiveOffset, txnOp); err != nil {
			return cleanupTableID, err
		}
	}
	return cleanupTableID, nil
}

func autoIncrTypeMax(typ types.T) (uint64, bool) {
	switch typ {
	case types.T_uint8:
		return math.MaxUint8, true
	case types.T_uint16:
		return math.MaxUint16, true
	case types.T_uint32:
		return math.MaxUint32, true
	case types.T_uint64:
		return math.MaxUint64, true
	case types.T_int8:
		return math.MaxInt8, true
	case types.T_int16:
		return math.MaxInt16, true
	case types.T_int32:
		return math.MaxInt32, true
	case types.T_int64:
		return math.MaxInt64, true
	default:
		return 0, false
	}
}

func clampAutoIncrSourceOffset(typ types.T, offset uint64) uint64 {
	limit, bounded := autoIncrTypeMax(typ)
	if !bounded {
		return offset
	}
	if offset > limit {
		return limit
	}
	return offset
}

func (s *storage) Rename(
	ctx context.Context,
	def *plan.TableDef,
	oldName, newName string,
	metadata partition.PartitionMetadata,
	txnOp client.TxnOperator,
) error {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	opts := executor.Options{}.
		WithTxn(txnOp).
		WithAccountID(accountID)

	if txnOp != nil {
		InvalidatePartitionMetadata(txnOp, def.TblId)
		opts = opts.WithDisableIncrStatement()
	}

	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			for _, p := range metadata.Partitions {
				child := GetPartitionTableName(newName, p.Name)
				txn.Use(metadata.DatabaseName)
				res, err := txn.Exec("rename table "+sqlquote.Ident(p.PartitionTableName)+" to "+sqlquote.Ident(child),
					executor.StatementOption{}.WithIgnoreForeignKey().WithIgnorePublish())
				if err != nil {
					return err
				}
				res.Close()
				txn.Use(catalog.MO_CATALOG)
				res, err = txn.Exec(fmt.Sprintf("update %s set partition_table_name = ? where partition_id = %d and primary_table_id = %d",
					catalog.MOPartitionTables, p.PartitionID, metadata.TableID), executor.StatementOption{}.WithParams([]string{child}))
				if err != nil {
					return err
				}
				res.Close()
				if res.AffectedRows != 1 {
					return moerr.NewInternalErrorf(ctx, "cannot rename partition %d", p.PartitionID)
				}
			}
			txn.Use(catalog.MO_CATALOG)
			res, err := txn.Exec(fmt.Sprintf("update %s set table_name = ? where table_id = %d", catalog.MOPartitionMetadata, metadata.TableID), executor.StatementOption{}.WithParams([]string{newName}))
			if err != nil {
				return err
			}
			res.Close()
			return nil
		},
		opts,
	)
}

func (s *storage) AddPartitions(
	ctx context.Context,
	def *plan.TableDef,
	metadata partition.PartitionMetadata,
	partitions []partition.Partition,
	txnOp client.TxnOperator,
) error {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	opts := executor.Options{}.
		WithTxn(txnOp).
		WithAccountID(accountID).
		WithAdjustTableExtraFunc(
			func(extra *api.SchemaExtra) error {
				extra.ParentTableID = metadata.TableID
				extra.FeatureFlag |= features.Partition
				return nil
			},
		)
	if txnOp != nil {
		InvalidatePartitionMetadata(txnOp, def.TblId)
		opts = opts.WithDisableIncrStatement()
	}

	metadata.Partitions = append(slices.Clip(metadata.Partitions), partitions...)
	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			stmt, err := s.replayPartitionCreate(ctx, def, txn)
			if err != nil {
				return err
			}
			defer stmt.Free()

			err = s.updatePartitionCount(
				ctx,
				metadata,
				txn,
			)
			if err != nil {
				return err
			}

			for _, p := range partitions {
				err := s.createPartitionTable(
					def,
					stmt,
					metadata,
					p,
					txn,
				)
				if err != nil {
					return err
				}
			}
			return nil
		},
		opts,
	)
}

func (s *storage) DropPartitions(
	ctx context.Context,
	def *plan.TableDef,
	metadata partition.PartitionMetadata,
	partitions []string,
	partitionDefs []*plan.PartitionDef,
	txnOp client.TxnOperator,
) error {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	opts := executor.Options{}.
		WithTxn(txnOp).
		WithAccountID(accountID)

	if txnOp != nil {
		InvalidatePartitionMetadata(txnOp, def.TblId)
		opts = opts.WithDisableIncrStatement()
	}

	selected, err := ResolvePartitionNames(ctx, metadata, partitions)
	if err != nil || len(partitions) == 0 {
		return moerr.NewDropPartitionNonExistent(ctx)
	}
	// Metadata slices can be shared with already opened relations. Never
	// compact or rewrite the cached backing array, even on a failing statement.
	kept := make([]partition.Partition, 0, len(metadata.Partitions))
	removed := make([]partition.Partition, 0, len(partitions))
	ids := make([]string, 0, len(partitions))
	for i, p := range metadata.Partitions {
		if selected[i] {
			removed = append(removed, p)
			ids = append(ids, fmt.Sprint(p.PartitionID))
		} else {
			kept = append(kept, p)
		}
	}
	if len(removed) != len(partitions) {
		return moerr.NewDropPartitionNonExistent(ctx)
	}
	if len(kept) == 0 {
		return moerr.NewErrDropLastPartition(ctx)
	}
	if len(kept) != len(partitionDefs) {
		return moerr.NewInternalError(ctx, "partition definition count mismatch")
	}
	metadata.Partitions = kept
	return s.exec.ExecTxn(ctx, func(txn executor.TxnExecutor) error {
		txn.Use(catalog.MO_CATALOG)
		res, err := txn.Exec(fmt.Sprintf("delete from %s where primary_table_id = %d and partition_id in (%s)",
			catalog.MOPartitionTables, metadata.TableID, strings.Join(ids, ",")), executor.StatementOption{})
		if err != nil {
			return err
		}
		res.Close()
		if res.AffectedRows != uint64(len(removed)) {
			return moerr.NewInternalErrorf(ctx, "partition delete expected %d rows, got %d", len(removed), res.AffectedRows)
		}
		if err := s.updatePartitionCount(ctx, metadata, txn); err != nil {
			return err
		}
		for i, p := range kept {
			if p.Position == uint32(i) {
				continue
			}
			// RANGE expressions include the previous upper bound. Moving just
			// the ordinal would leave an unrouteable gap after a middle DROP.
			assignment := fmt.Sprintf("partition_ordinal_position = %d", i)
			opt := executor.StatementOption{}
			if def := partitionDefs[i].GetDef(); def != nil {
				expr, err := def.Marshal()
				if err != nil {
					return err
				}
				assignment += ", partition_expression = ?"
				opt = opt.WithParams([]string{string(expr)})
			}
			res, err = txn.Exec(fmt.Sprintf("update %s set %s where partition_id = %d and primary_table_id = %d", catalog.MOPartitionTables, assignment, p.PartitionID, metadata.TableID), opt)
			if err != nil {
				return err
			}
			res.Close()
			if res.AffectedRows != 1 {
				return moerr.NewInternalErrorf(ctx, "cannot move partition %d", p.PartitionID)
			}
		}
		txn.Use(metadata.DatabaseName)
		for _, p := range removed {
			res, err := txn.Exec("drop table "+sqlquote.Ident(p.PartitionTableName), executor.StatementOption{}.WithIgnoreForeignKey().WithIgnorePublish())
			if err != nil {
				return err
			}
			res.Close()
		}
		return nil
	}, opts)
}

func (s *storage) TruncatePartitions(
	ctx context.Context,
	def *plan.TableDef,
	metadata partition.PartitionMetadata,
	partitions []string,
	txnOp client.TxnOperator,
) error {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	opts := executor.Options{}.
		WithTxn(txnOp).
		WithAccountID(accountID).
		WithAdjustTableExtraFunc(
			func(extra *api.SchemaExtra) error {
				extra.ParentTableID = def.TblId
				extra.FeatureFlag |= features.Partition
				return nil
			},
		)

	if txnOp != nil {
		InvalidatePartitionMetadata(txnOp, def.TblId)
		opts = opts.WithDisableIncrStatement()
	}

	selected, err := ResolvePartitionNames(ctx, metadata, partitions)
	if err != nil {
		return err
	}
	targets := make([]partition.Partition, 0, len(partitions))
	for i, p := range metadata.Partitions {
		if selected[i] {
			targets = append(targets, p)
		}
	}
	if len(targets) != len(partitions) {
		return moerr.NewInvalidInput(ctx, "duplicate partition in TRUNCATE PARTITION")
	}
	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			for _, target := range targets {
				name := target.PartitionTableName
				txn.Use(metadata.DatabaseName)
				res, err := txn.Exec(
					"truncate table "+sqlquote.Ident(name),
					executor.StatementOption{}.
						WithIgnoreForeignKey().
						WithIgnorePublish(),
				)
				if err != nil {
					return err
				}
				res.Close()

				id, err := s.getTableIDByTableNameAndDatabaseName(
					name,
					metadata.DatabaseName,
					txn,
				)
				if err != nil {
					return err
				}

				txn.Use(catalog.MO_CATALOG)
				res, err = txn.Exec(
					fmt.Sprintf("update %s set partition_id = %d where partition_id = %d and primary_table_id = %d",
						catalog.MOPartitionTables,
						id,
						target.PartitionID,
						metadata.TableID,
					),
					executor.StatementOption{},
				)
				if err != nil {
					return err
				}
				res.Close()
				if res.AffectedRows != 1 {
					return moerr.NewInternalErrorf(ctx, "cannot replace partition %d", target.PartitionID)
				}
			}

			return nil
		},
		opts,
	)
}

func (s *storage) Delete(
	ctx context.Context,
	metadata partition.PartitionMetadata,
	txnOp client.TxnOperator,
) error {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	opts := executor.Options{}.
		WithTxn(txnOp).
		WithAccountID(accountID)
	if txnOp != nil {
		InvalidatePartitionMetadata(txnOp, metadata.TableID)
		opts = opts.WithDisableIncrStatement()
	}

	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			txn.Use(catalog.MO_CATALOG)
			res, err := txn.Exec(
				fmt.Sprintf(
					"delete from %s where table_id = %d",
					catalog.MOPartitionMetadata,
					metadata.TableID,
				),
				executor.StatementOption{},
			)
			if err != nil {
				return err
			}
			res.Close()

			res, err = txn.Exec(
				fmt.Sprintf(
					"delete from %s where primary_table_id = %d",
					catalog.MOPartitionTables,
					metadata.TableID,
				),
				executor.StatementOption{},
			)
			if err != nil {
				return err
			}
			res.Close()

			txn.Use(metadata.DatabaseName)
			for _, p := range metadata.Partitions {
				res, err = txn.Exec(
					"drop table "+sqlquote.Ident(p.PartitionTableName),
					executor.StatementOption{}.
						WithIgnorePublish().
						WithIgnoreForeignKey(),
				)
				if err != nil {
					return err
				}
				res.Close()
			}
			return nil
		},
		opts,
	)
}

func (s *storage) createPartitionTable(
	def *plan.TableDef,
	stmt *tree.CreateTable,
	metadata partition.PartitionMetadata,
	partition partition.Partition,
	txn executor.TxnExecutor,
) error {
	// create partition table using primary table's schema
	createPartitionTable := func() error {
		txn.Use(def.DbName)
		sql := getPartitionTableCreateSQL(
			stmt,
			partition,
		)
		res, err := txn.Exec(
			sql,
			partitionCreateOptions(stmt, executor.StatementOption{}.
				WithDisableLock().
				WithIgnoreForeignKey().
				WithIgnorePublish()).WithPartitionIndexOrder(def.Indexes),
		)
		if err != nil {
			return err
		}
		res.Close()

		partitionID, err := s.getTableIDByTableNameAndDatabaseName(
			partition.PartitionTableName,
			def.DbName,
			txn,
		)
		if err != nil {
			return err
		}
		partition.PartitionID = partitionID
		return nil
	}

	bs, err := partition.Expr.Marshal()
	if err != nil {
		return err
	}

	// add partition metadata to mo_catalog.mo_partitions
	addPartitionMetadata := func() error {
		txn.Use(catalog.MO_CATALOG)
		sql := fmt.Sprintf(
			`insert into %s.%s 
			(
				partition_id, 
				partition_table_name, 
				primary_table_id, 
				partition_name, 
				partition_ordinal_position, 
				partition_expression_str,
				partition_expression
			)
			values
			(
				?,
				?, 
				?, 
				?, 
				?, 
				?,
				?
			)`,
			catalog.MO_CATALOG,
			catalog.MOPartitionTables,
		)

		res, err := txn.Exec(
			sql,
			executor.StatementOption{}.WithParams(
				[]string{
					fmt.Sprintf("%d", partition.PartitionID),
					partition.PartitionTableName,
					fmt.Sprintf("%d", metadata.TableID),
					partition.Name,
					fmt.Sprintf("%d", partition.Position),
					partition.ExprStr,
					string(bs),
				},
			),
		)
		if err != nil {
			return err
		}

		res.Close()
		return nil
	}

	if err := createPartitionTable(); err != nil {
		return err
	}
	return addPartitionMetadata()
}

func (s *storage) getTableIDByTableNameAndDatabaseName(
	tableName string,
	databaseName string,
	txn executor.TxnExecutor,
) (uint64, error) {
	txn.Use(catalog.MO_CATALOG)

	const sql = "select rel_id from mo_catalog.mo_tables where relname = ? and reldatabase = ?"
	res, err := txn.Exec(sql, executor.StatementOption{}.WithParams([]string{tableName, databaseName}))
	if err != nil {
		return 0, err
	}
	defer res.Close()

	var id uint64
	count := 0
	res.ReadRows(func(rows int, cols []*vector.Vector) bool {
		if rows > 0 {
			id = executor.GetFixedRows[uint64](cols[0])[0]
		}
		count += rows
		return true
	})
	if count != 1 || id == 0 {
		return 0, moerr.NewInternalErrorNoCtxf("expected one physical partition for %q.%q", databaseName, tableName)
	}
	return id, nil
}

func (s *storage) createPartitionMetadata(
	metadata partition.PartitionMetadata,
	txn executor.TxnExecutor,
) error {
	txn.Use(catalog.MO_CATALOG)

	sql := getInsertMetadataSQL(
		metadata,
	)

	res, err := txn.Exec(
		sql,
		executor.StatementOption{},
	)
	if err != nil {
		return err
	}

	res.Close()
	return nil
}

func (s *storage) updatePartitionCount(
	ctx context.Context,
	metadata partition.PartitionMetadata,
	txn executor.TxnExecutor,
) error {
	txn.Use(catalog.MO_CATALOG)

	sql := fmt.Sprintf(`
		update %s.%s
		set partition_count = %d
		where table_id = %d
	`,
		catalog.MO_CATALOG,
		catalog.MOPartitionMetadata,
		len(metadata.Partitions),
		metadata.TableID,
	)

	res, err := txn.Exec(
		sql,
		executor.StatementOption{},
	)
	if err != nil {
		return err
	}
	res.Close()
	if res.AffectedRows != 1 {
		return moerr.NewInternalErrorf(ctx, "cannot update partition count for table %d", metadata.TableID)
	}
	return nil
}

func repartitionCopyStatement(def *plan.TableDef, target string) (string, executor.StatementOption) {
	names := make([]string, 0, len(def.Cols))
	var autoCols []string
	for _, col := range def.Cols {
		if col.Hidden {
			continue
		}
		names = append(names, sqlquote.Ident(col.GetOriginCaseName()))
		if col.Typ.AutoIncr {
			autoCols = append(autoCols, col.Name)
		}
	}
	slices.Sort(autoCols)
	opts := executor.StatementOption{}.WithRepartitionCopy(def.DbName, def.Name, target, autoCols)
	columns := strings.Join(names, ", ")
	return fmt.Sprintf("insert into %s (%s) select %s from %s",
		sqlquote.Ident(target), columns, columns, sqlquote.Ident(def.Name)), opts
}

func partitionCreateOptions(stmt *tree.CreateTable, opts executor.StatementOption) executor.StatementOption {
	return opts.WithInheritedTableDefault(stmt.InheritedTableDefault).
		WithInheritedEnumSetTypes(stmt.InheritedEnumSetTypes).
		WithInheritedDefaults(stmt.InheritedDefaults).
		WithInheritedChecks(stmt.InheritedChecks).
		WithInheritedGenerated(stmt.InheritedGenerated).
		WithInheritedLegacyBinaryPrefixIndexes(stmt.InheritedLegacyBinaryPrefixIndexes)
}

func (s *storage) replayPartitionCreate(ctx context.Context, def *plan.TableDef, txn executor.TxnExecutor) (*tree.CreateTable, error) {
	stmt, err := s.parsePartitionCreate(ctx, def)
	if err != nil {
		return nil, err
	}
	var invisible []string
	if len(def.Indexes) > 0 {
		invisible, err = executor.ReadInvisibleIndexNames(def.TblId, "", func(sql string) (executor.Result, error) {
			return txn.Exec(sql, executor.StatementOption{}.WithDisableLog())
		})
		if err != nil {
			stmt.Free()
			return nil, err
		}
	}

	indexes, err := reconstructPartitionIndexes(ctx, def, invisible)
	if err != nil {
		stmt.Free()
		return nil, err
	}
	// The parsed SQL owns column declarations and partition options. Indexes
	// can be stale even when the live table has no indexes left.
	stmt.Defs = slices.DeleteFunc(stmt.Defs, func(def tree.TableDef) bool {
		switch node := def.(type) {
		case *tree.Index, *tree.UniqueIndex, *tree.FullTextIndex:
			node.(interface{ Free() }).Free()
			return true
		case *tree.ColumnTableDef:
			node.Attributes = slices.DeleteFunc(node.Attributes, func(attr tree.ColumnAttribute) bool {
				switch unique := attr.(type) {
				case *tree.AttributeUnique, *tree.AttributeUniqueKey:
					unique.(interface{ Free() }).Free()
					return true
				default:
					return false
				}
			})
		}
		return false
	})
	stmt.Defs = append(stmt.Defs, indexes...)
	return stmt, nil
}

// reconstructPartitionIndexes renders logical index declarations from the live
// catalog. The saved CREATE can predate ALTER or CREATE/DROP INDEX.
func reconstructPartitionIndexes(ctx context.Context, table *plan.TableDef, invisible []string) ([]tree.TableDef, error) {
	if len(table.Indexes) == 0 {
		return nil, nil
	}
	columns := make(map[string]string, len(table.Cols))
	for _, col := range table.Cols {
		if !col.Hidden && col.Name != catalog.Row_ID {
			columns[col.Name] = col.GetOriginCaseName()
		}
	}
	logical := make(map[string]*plan.IndexDef)
	roles := make(map[string]map[string]bool)
	var ddl strings.Builder
	for _, index := range table.Indexes {
		name := index.GetIndexName()
		fail := func() error {
			return moerr.NewInvalidInputf(ctx, "cannot reconstruct partition index '%s' from catalog metadata", name)
		}
		algo := catalog.ToLower(index.GetIndexAlgo())
		fullText := catalog.IsFullTextIndexAlgo(algo) || catalog.IsFullText2IndexAlgo(algo)
		regular := catalog.IsRegularIndexAlgo(algo)
		multiTable := index.GetIndexAlgoTableType() != ""
		if name == "" || (index.Unique && algo != "") || (regular && multiTable) {
			return nil, fail()
		}
		key := sqlcompat.ToLower(name)
		if prior := logical[key]; prior != nil {
			if !multiTable || roles[key] == nil || roles[key][index.IndexAlgoTableType] ||
				name != prior.IndexName || index.IndexAlgo != prior.IndexAlgo ||
				index.IndexAlgoParams != prior.IndexAlgoParams || index.Comment != prior.Comment ||
				!slices.Equal(index.Parts, prior.Parts) || !slices.Equal(index.IncludedColumns, prior.IncludedColumns) {
				return nil, fail()
			}
			roles[key][index.IndexAlgoTableType] = true
			continue
		}

		parts := index.Parts
		if n := len(parts); n > 0 && catalog.IsAlias(parts[n-1]) &&
			!index.Unique && regular && table.Pkey.GetPkeyColName() != "" &&
			parts[n-1] == catalog.CreateAlias(table.Pkey.GetPkeyColName()) {
			parts = parts[:n-1]
		}
		if len(parts) == 0 {
			return nil, fail()
		}
		for _, part := range parts {
			if catalog.IsAlias(part) || columns[part] == "" {
				return nil, fail()
			}
		}
		lengths, err := catalog.IndexPrefixLengthsFromParamsWithError(index.IndexAlgoParams)
		if err != nil {
			return nil, err
		}
		for part := range lengths {
			if !slices.Contains(parts, part) || (!regular && !catalog.IsMasterIndexAlgo(algo)) {
				return nil, fail()
			}
		}
		var params map[string]string
		var options string
		if index.IndexAlgoParams != "" {
			params, err = catalog.IndexParamsStringToMap(index.IndexAlgoParams)
			if err != nil {
				return nil, err
			}
			options, err = catalog.IndexParamsToStringList(index.IndexAlgoParams)
			if err != nil {
				return nil, err
			}
		}
		order := params[catalog.IndexAlgoParamKeyPartOrder]
		if order != "" && (len(order) != len(parts) || strings.Trim(order, "AD") != "" ||
			!regular || catalog.IsRTreeIndexAlgo(algo)) {
			return nil, fail()
		}
		parser := params["parser"]
		if parser != "" && !fullText {
			return nil, fail()
		}
		included := index.IncludedColumns
		if len(included) == 0 {
			included, err = catalog.ParseIncludeColumnsValue(params[catalog.IncludedColumns])
			if err != nil {
				return nil, err
			}
		}
		for _, part := range included {
			if columns[part] == "" {
				return nil, fail()
			}
		}
		for param, value := range params {
			switch param {
			case catalog.IndexAlgoParamPrefixLengths, catalog.IndexAlgoParamPrefixLengthsV2, catalog.IndexAlgoParamKeyPartOrder,
				"parser", catalog.IncludedColumns:
				continue
			case catalog.IndexAlgoParamKeyEncoding:
				// This storage marker has no SQL spelling. The compiler
				// receives it separately in the source index definitions.
				if value != catalog.IndexKeyEncodingUnicodeCIV1 || len(params) != 1 || !index.Unique || len(parts) != 1 {
					return nil, fail()
				}
				if !slices.ContainsFunc(table.Cols, func(c *plan.ColDef) bool {
					return c.Name == parts[0] && types.T(c.Typ.Id) == types.T_varchar
				}) {
					return nil, fail()
				}
				continue
			case catalog.IndexAlgoParamBinaryPrefixEncoding:
				if value == catalog.IndexBinaryPrefixEncodingBytesV1 {
					continue
				}
			case catalog.Async, catalog.AutoUpdate, catalog.IndexAlgoParamPositionFree:
				if value == "false" {
					continue
				}
			}
			// Reject options the catalog formatter would silently omit.
			single, err := catalog.IndexParamsMapToJsonString(map[string]string{param: value})
			if err != nil {
				return nil, err
			}
			sql, err := catalog.IndexParamsToStringList(single)
			if err != nil {
				return nil, err
			}
			if sql == "" || regular {
				return nil, fail()
			}
		}

		logical[key] = index
		if multiTable {
			roles[key] = map[string]bool{index.IndexAlgoTableType: true}
		}
		if ddl.Len() != 0 {
			ddl.WriteString(", ")
		}
		switch {
		case index.Unique:
			ddl.WriteString("unique key ")
		case fullText:
			ddl.WriteString(algo + " ")
		default:
			ddl.WriteString("index ")
		}
		ddl.WriteString(sqlquote.Ident(name))
		if !fullText && algo != "" {
			ddl.WriteString(" using " + algo)
		}
		ddl.WriteString(" (")
		for i, part := range parts {
			if i != 0 {
				ddl.WriteString(", ")
			}
			ddl.WriteString(sqlquote.Ident(columns[part]))
			if length := lengths[part]; length > 0 {
				fmt.Fprintf(&ddl, "(%d)", length)
			}
			if i < len(order) && order[i] == 'D' {
				ddl.WriteString(" desc")
			}
		}
		ddl.WriteByte(')')
		if len(included) > 0 {
			ddl.WriteString(" include (")
			for i, part := range included {
				if i != 0 {
					ddl.WriteString(", ")
				}
				ddl.WriteString(sqlquote.Ident(columns[part]))
			}
			ddl.WriteByte(')')
		}
		if parser != "" {
			ddl.WriteString(" with parser " + sqlquote.Ident(parser))
		}
		ddl.WriteString(options)
		if index.Comment != "" {
			ddl.WriteString(" comment " + sqlquote.String(index.Comment))
		}
		if slices.ContainsFunc(invisible, func(other string) bool { return sqlcompat.EqualFold(name, other) }) {
			ddl.WriteString(" invisible")
		} else {
			ddl.WriteString(" visible")
		}
	}
	parsed, err := parsers.ParseOne(ctx, dialect.MYSQL, "create table replay_indexes ("+ddl.String()+")", 1)
	if err != nil {
		return nil, err
	}
	stmt := parsed.(*tree.CreateTable)
	if len(stmt.Defs) != len(logical) {
		stmt.Free()
		return nil, moerr.NewInvalidInput(ctx, "cannot reconstruct partition index declarations from catalog metadata")
	}
	defs := stmt.Defs
	stmt.Defs = nil
	stmt.Free()
	return defs, nil
}

// Rebuilds start from the catalog SQL for partition options. Structured
// metadata owns CHECK expressions and the member boundaries of ENUM/SET.
func (s *storage) parsePartitionCreate(ctx context.Context, def *plan.TableDef) (*tree.CreateTable, error) {
	stmt, err := parsers.ParsePartitionCreate(ctx, def, 1, "")
	if err != nil {
		return nil, err
	}
	if err := restorePartitionChecks(ctx, stmt, def.Checks, def.NotEnforcedChecks()); err != nil {
		stmt.Free()
		return nil, err
	}
	if err := s.inheritPartitionColumns(ctx, stmt, def); err != nil {
		stmt.Free()
		return nil, err
	}
	return stmt, nil
}

// CREATE LIKE in older builds persisted a partition skeleton without the
// checks it had already installed in the catalog. Render from the complete
// structured list when present. SQL-only legacy tables keep their parsed CHECKs.
func restorePartitionChecks(ctx context.Context, stmt *tree.CreateTable, checks []*plan.CheckDef, disabled []string) error {
	if len(checks) == 0 {
		return nil
	}
	var ddl strings.Builder
	ddl.WriteString("create table t (id int")
	for _, check := range checks {
		if check == nil || check.OriginSql == "" {
			return moerr.NewInternalError(ctx, "invalid partition table CHECK metadata")
		}
		fmt.Fprintf(&ddl, ", constraint %s check (%s)", sqlquote.Ident(check.Name), check.OriginSql)
	}
	ddl.WriteByte(')')
	parsed, err := parsers.ParseOne(ctx, dialect.MYSQL, ddl.String(), 1)
	if err != nil {
		return err
	}
	replay := parsed.(*tree.CreateTable)
	defer replay.Free()
	checkIndex := 0
	applyEnforced := func(name string, enforced *bool) error {
		checkIndex++
		if checkIndex > len(checks) || checks[checkIndex-1] == nil || !sqlcompat.EqualFold(name, checks[checkIndex-1].Name) {
			return moerr.NewInternalErrorf(ctx, "partition CHECK metadata mismatch for %q", name)
		}
		*enforced = true
		for _, disabledName := range disabled {
			if sqlcompat.EqualFold(disabledName, checks[checkIndex-1].Name) {
				*enforced = false
				break
			}
		}
		return nil
	}
	for _, item := range replay.Defs[1:] {
		switch d := item.(type) {
		case *tree.CheckIndex:
			if err := applyEnforced(d.ConstraintSymbol, &d.Enforced); err != nil {
				return err
			}
		case *tree.ColumnTableDef:
			for _, attr := range d.Attributes {
				if check, ok := attr.(*tree.AttributeCheckConstraint); ok {
					if err := applyEnforced(check.Name, &check.Enforced); err != nil {
						return err
					}
				}
			}
		}
	}

	stmt.Defs = slices.DeleteFunc(stmt.Defs, func(def tree.TableDef) bool {
		switch d := def.(type) {
		case *tree.CheckIndex:
			d.Free()
			return true
		case *tree.ColumnTableDef:
			d.Attributes = slices.DeleteFunc(d.Attributes, func(attr tree.ColumnAttribute) bool {
				if check, ok := attr.(*tree.AttributeCheckConstraint); ok {
					check.Free()
					return true
				}
				return false
			})
		}
		return false
	})
	stmt.Defs = append(stmt.Defs, replay.Defs[1:]...)
	replay.Defs = replay.Defs[:1]
	return nil
}

func (s *storage) inheritPartitionColumns(ctx context.Context, stmt *tree.CreateTable, def *plan.TableDef) error {
	source := *def
	placeholders := stmt.InheritedGenerated
	if s.validateGenerated != nil {
		if err := s.validateGenerated(ctx, &source, stmt); err != nil {
			return err
		}
	}
	stmt.InheritedTableDefault = tree.NewInheritedTableDefault(&source)
	stmt.InheritedDefaults = tree.InheritedDefaults(&source)
	stmt.InheritedChecks = tree.InheritedChecks(&source)
	stmt.InheritedGenerated = tree.InheritedGenerated(&source)
	legacyBinaryPrefix, err := catalog.LegacyBinaryPrefixIndexNames(&source)
	if err != nil {
		return err
	}
	stmt.InheritedLegacyBinaryPrefixIndexes = legacyBinaryPrefix
	for name, generated := range stmt.InheritedGenerated {
		generated.RequireSameBinding = true
		generated.AllowPlaceholder = placeholders[name].AllowPlaceholder
		stmt.InheritedGenerated[name] = generated
	}
	stmt.InheritedEnumSetTypes = tree.InheritedEnumSetTypes(&source)
	if len(stmt.InheritedEnumSetTypes) == 0 {
		return nil
	}
	for _, item := range stmt.Defs {
		col, ok := item.(*tree.ColumnTableDef)
		if !ok {
			continue
		}
		domain, ok := stmt.InheritedEnumSetTypes[sqlcompat.ToLower(col.Name.ColName())]
		if !ok {
			continue
		}
		if domain.Id != int32(types.T_enum) {
			continue
		}
		members, err := types.DecodeEnumMembers(domain.Enumvalues, domain.EnumEncoding)
		if err != nil {
			return err
		}
		typ, ok := col.Type.(*tree.T)
		if !ok || typ.InternalType.Oid != uint32(defines.MYSQL_TYPE_ENUM) {
			return moerr.NewInternalErrorf(ctx, "unexpected type for partition ENUM column %q", col.Name.ColName())
		}
		typ.InternalType.EnumValues = members
	}
	return nil
}

func getPartitionTableCreateSQL(
	stmt *tree.CreateTable,
	partition partition.Partition,
) string {
	v := stmt.PartitionOption
	table := stmt.Table
	stmt.PartitionOption = nil
	defer func() {
		stmt.PartitionOption = v
		stmt.Table = table
	}()

	stmt.Table = *tree.NewTableName(
		tree.Identifier(partition.PartitionTableName),
		table.ObjectNamePrefix,
		table.AtTsExpr,
	)
	return stmt.ReplaySQL()
}

func getInsertMetadataSQL(
	metadata partition.PartitionMetadata,
) string {
	return fmt.Sprintf(`
		insert into %s.%s 
			(
				table_id,
				table_name,
				database_name,
				partition_method,
				partition_description,
				partition_count
			)
		values
			(
				%d, 
				'%s', 
				'%s',
				'%s', 
				'%s',
				 %d
			)`,
		catalog.MO_CATALOG,
		catalog.MOPartitionMetadata,
		metadata.TableID,
		metadata.TableName,
		metadata.DatabaseName,
		metadata.Method.String(),
		metadata.Description,
		len(metadata.Partitions),
	)
}

func getExprWithRowID(v []byte) *plan.Expr {
	e := &plan.Expr{}
	err := e.Unmarshal(v)
	if err != nil {
		panic(err)
	}
	resetPosWithRowID(e)
	return e
}

func resetPosWithRowID(expr *plan.Expr) {
	switch e := expr.Expr.(type) {
	case *plan.Expr_F:
		for i := range e.F.Args {
			switch col := e.F.Args[i].Expr.(type) {
			case *plan.Expr_Col:
				col.Col.ColPos++
			case *plan.Expr_F:
				resetPosWithRowID(e.F.Args[i])
			}
		}
	}
}
