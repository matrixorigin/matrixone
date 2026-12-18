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
	"strings"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

const (
	txnBasedMetadataCacheKey = "partitionservice.metadata.%d"
)

type storage struct {
	sid               string
	exec              executor.SQLExecutor
	eng               engine.Engine
	validateGenerated func(context.Context, *plan.TableDef, *tree.CreateTable) error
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

	opts := executor.Options{}.
		WithTxn(txnOp).
		WithDatabase(catalog.MO_CATALOG).
		WithAccountID(accountID)
	if txnOp != nil {
		key = fmt.Sprintf(txnBasedMetadataCacheKey, tableID)
		if v, ok := txnOp.Get(key); ok {
			return v.(partition.PartitionMetadata), true, nil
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
			res.ReadRows(
				func(
					rows int,
					cols []*vector.Vector,
				) bool {
					if rows > 1 {
						panic(fmt.Sprintf("BUG: read %d partition metadata rows, expect 1", rows))
					}

					found = true
					for i := 0; i < rows; i++ {
						metadata.TableID = tableID
						metadata.TableName = executor.GetStringRows(cols[0])[i]
						metadata.DatabaseName = executor.GetStringRows(cols[1])[i]
						metadata.Method = partition.PartitionMethod(
							partition.PartitionMethod_value[executor.GetStringRows(cols[2])[i]],
						)
						metadata.Description = executor.GetStringRows(cols[3])[i]
						n = executor.GetFixedRows[uint32](cols[4])[i]
					}
					return true
				},
			)
			res.Close()

			if !found {
				return nil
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
					found = true
					for i := 0; i < rows; i++ {
						v := []byte(executor.GetStringRows(cols[5])[i])
						expr := &plan.Expr{}
						err = expr.Unmarshal(v)
						if err != nil {
							panic(err)
						}
						metadata.Partitions = append(
							metadata.Partitions,
							partition.Partition{
								PartitionID:        executor.GetFixedRows[uint64](cols[0])[i],
								PrimaryTableID:     tableID,
								PartitionTableName: executor.GetStringRows(cols[1])[i],
								Name:               executor.GetStringRows(cols[2])[i],
								Position:           executor.GetFixedRows[uint32](cols[3])[i],
								ExprStr:            executor.GetStringRows(cols[4])[i],
								Expr:               expr,
								ExprWithRowID:      getExprWithRowID(v),
							},
						)
					}
					return true
				},
			)
			res.Close()

			if n != uint32(len(metadata.Partitions)) {
				panic(
					fmt.Sprintf("partition count not match, expect %d, got %d",
						n,
						len(metadata.Partitions)),
				)
			}

			return nil
		},
		opts,
	)
	if found && txnOp != nil {
		txnOp.Set(key, metadata)
	}
	return metadata, found, err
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
		txnOp.Delete(fmt.Sprintf(txnBasedMetadataCacheKey, def.TblId))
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
		txnOp.Delete(fmt.Sprintf(txnBasedMetadataCacheKey, tableID))
		opts = opts.WithDisableIncrStatement()
	}

	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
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
			sql := tree.StringWithOpts(
				stmt,
				dialect.MYSQL,
				tree.WithQuoteIdentifier(),
				tree.WithSingleQuoteString(),
				tree.WithReplayableComparisonOps(),
			)

			stmt.PartitionOption = originalPartitionOption

			// 1. create a temporary table
			txn.Use(def.DbName)
			rs, err := txn.Exec(
				sql,
				partitionCreateOptions(stmt, replacement),
			)
			if err != nil {
				return err
			}
			rs.Close()

			// 2. Copy the source rows into the new partition layout.
			copySQL, copyOpts := repartitionCopyStatement(def, tmp)
			rs, err = txn.Exec(copySQL, copyOpts)
			if err != nil {
				return err
			}
			rs.Close()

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
		txnOp.Delete(fmt.Sprintf(txnBasedMetadataCacheKey, def.TblId))
		opts = opts.WithDisableIncrStatement()
	}

	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			for _, p := range metadata.Partitions {
				txn.Use(metadata.DatabaseName)
				res, err := txn.Exec(
					fmt.Sprintf(
						"rename table `%s` to `%s`",
						p.PartitionTableName,
						GetPartitionTableName(newName, p.Name),
					),
					executor.StatementOption{}.
						WithIgnoreForeignKey().
						WithIgnorePublish(),
				)
				if err != nil {
					return err
				}
				res.Close()

				txn.Use(catalog.MO_CATALOG)
				res, err = txn.Exec(
					fmt.Sprintf("update %s set partition_table_name = '%s' where partition_table_name = '%s' and primary_table_id = %d",
						catalog.MOPartitionTables,
						GetPartitionTableName(newName, p.Name),
						p.PartitionTableName,
						metadata.TableID,
					),
					executor.StatementOption{},
				)
				if err != nil {
					return err
				}
				res.Close()

				res, err = txn.Exec(
					fmt.Sprintf("update %s set table_name = '%s' where table_id = %d",
						catalog.MOPartitionMetadata,
						newName,
						metadata.TableID,
					),
					executor.StatementOption{},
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
		txnOp.Delete(fmt.Sprintf(txnBasedMetadataCacheKey, def.TblId))
		opts = opts.WithDisableIncrStatement()
	}

	metadata.Partitions = append(metadata.Partitions, partitions...)
	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			stmt, err := s.replayPartitionCreate(ctx, def, txn)
			if err != nil {
				return err
			}
			defer stmt.Free()

			err = s.updatePartitionCount(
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
		txnOp.Delete(fmt.Sprintf(txnBasedMetadataCacheKey, def.TblId))
		opts = opts.WithDisableIncrStatement()
	}

	whereCause := ""
	tables := make([]string, 0, len(partitions))
	for _, p := range partitions {
		found := false
		for i, mp := range metadata.Partitions {
			if p == mp.Name {
				metadata.Partitions = append(metadata.Partitions[:i], metadata.Partitions[i+1:]...)
				whereCause += fmt.Sprintf("'%s',", p)
				tables = append(tables, mp.PartitionTableName)
				found = true
				break
			}
		}
		if !found {
			return moerr.NewInvalidInput(ctx, fmt.Sprintf("partition %s not found", p))
		}
	}

	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			txn.Use(catalog.MO_CATALOG)
			err = s.updatePartitionCount(
				metadata,
				txn,
			)
			if err != nil {
				return err
			}

			res, err := txn.Exec(
				fmt.Sprintf("delete from %s where primary_table_id = %d and partition_name in (%s)",
					catalog.MOPartitionTables,
					metadata.TableID,
					whereCause[:len(whereCause)-1],
				),
				executor.StatementOption{},
			)
			if err != nil {
				return err
			}
			res.Close()

			for i, p := range metadata.Partitions {
				p.Position = uint32(i)

				res, err := txn.Exec(
					fmt.Sprintf("update %s set partition_ordinal_position = %d where partition_id = %d and primary_table_id = %d",
						catalog.MOPartitionTables,
						p.Position,
						p.PartitionID,
						metadata.TableID,
					),
					executor.StatementOption{},
				)
				if err != nil {
					return err
				}
				res.Close()
			}

			txn.Use(metadata.DatabaseName)
			for _, name := range tables {
				res, err = txn.Exec(
					fmt.Sprintf(
						"drop table `%s`",
						name,
					),
					executor.StatementOption{}.
						WithIgnoreForeignKey().
						WithIgnorePublish(),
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
		txnOp.Delete(fmt.Sprintf(txnBasedMetadataCacheKey, def.TblId))
		opts = opts.WithDisableIncrStatement()
	}

	tables := make([]string, 0, len(partitions))
	for _, p := range partitions {
		found := false
		for _, mp := range metadata.Partitions {
			if p == mp.Name {
				tables = append(tables, mp.PartitionTableName)
				found = true
				break
			}
		}
		if !found {
			return moerr.NewInvalidInput(ctx, fmt.Sprintf("partition %s not found", p))
		}
	}

	return s.exec.ExecTxn(
		ctx,
		func(txn executor.TxnExecutor) error {
			for _, name := range tables {
				txn.Use(metadata.DatabaseName)
				res, err := txn.Exec(
					fmt.Sprintf(
						"truncate table `%s`",
						name,
					),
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
					fmt.Sprintf("update %s set partition_id = %d where partition_table_name = '%s' and primary_table_id = %d",
						catalog.MOPartitionTables,
						id,
						name,
						metadata.TableID,
					),
					executor.StatementOption{},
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
		txnOp.Delete(fmt.Sprintf(txnBasedMetadataCacheKey, metadata.TableID))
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
					fmt.Sprintf(
						"drop table `%s`",
						p.PartitionTableName,
					),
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
				WithIgnorePublish()),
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

	sql := fmt.Sprintf("select rel_id from mo_catalog.mo_tables where relname = '%s' and reldatabase = '%s'",
		tableName,
		databaseName,
	)
	res, err := txn.Exec(
		sql,
		executor.StatementOption{},
	)
	if err != nil {
		return 0, err
	}
	defer res.Close()

	id := uint64(0)
	res.ReadRows(
		func(rows int, cols []*vector.Vector) bool {
			id = executor.GetFixedRows[uint64](cols[0])[0]
			return false
		},
	)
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
	return nil
}

func repartitionCopyStatement(def *plan.TableDef, target string) (string, executor.StatementOption) {
	columns := make([]string, 0, len(def.Cols))
	var copyGenerated bool
	for _, col := range def.Cols {
		if col.Hidden {
			continue
		}
		columns = append(columns, sqlquote.Ident(col.GetOriginCaseName()))
		// MatrixOne materializes both STORED and VIRTUAL generated columns.
		copyGenerated = copyGenerated || col.GeneratedCol != nil
	}
	var opts executor.StatementOption
	if copyGenerated {
		opts = opts.WithAlterTableCopy(def.DbName, &plan.AlterCopyOpt{TargetTableName: target}, nil)
	}
	projection := strings.Join(columns, ", ")
	return fmt.Sprintf("insert into %s (%s) select %s from %s",
		sqlquote.Ident(target), projection, projection, sqlquote.Ident(def.Name)), opts
}

func partitionCreateOptions(stmt *tree.CreateTable, opts executor.StatementOption) executor.StatementOption {
	return opts.WithInheritedTableDefault(stmt.InheritedTableDefault).
		WithInheritedEnumSetTypes(stmt.InheritedEnumSetTypes).
		WithInheritedDefaults(stmt.InheritedDefaults).
		WithInheritedChecks(stmt.InheritedChecks).
		WithInheritedGenerated(stmt.InheritedGenerated)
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
	parsed, err := parsers.ParseOne(ctx, dialect.MYSQL, def.Createsql, 1)
	var generatedSkeleton bool
	if err != nil && slices.ContainsFunc(def.Cols, func(col *plan.ColDef) bool {
		return col.GetGeneratedCol().GetExpr() != nil
	}) {
		if skeleton := partitionCreateGeneratedSkeleton(def.Createsql); skeleton != "" {
			parsed, err = parsers.ParseOne(ctx, dialect.MYSQL, skeleton, 1)
			generatedSkeleton = err == nil
		}
	}
	if err != nil {
		return nil, err
	}
	stmt, ok := parsed.(*tree.CreateTable)
	if !ok {
		parsed.Free()
		return nil, moerr.NewInternalError(ctx, "invalid partition table CREATE metadata")
	}
	if err := restorePartitionChecks(ctx, stmt, def.Checks); err != nil {
		stmt.Free()
		return nil, err
	}
	if generatedSkeleton {
		stmt.InheritedGenerated = tree.InheritedGeneratedForReplay(def)
	}
	if err := s.inheritPartitionColumns(ctx, stmt, def); err != nil {
		stmt.Free()
		return nil, err
	}
	return stmt, nil
}

// Old rel_createsql can contain an unquoted keyword in a generated column.
// Parse a skeleton with the same partition and constraint clauses. CREATE
// obtains each generated expression from InheritedGenerated (the bound catalog).
func partitionCreateGeneratedSkeleton(sql string) string {
	scanner := mysql.NewScanner(dialect.MYSQL, sql)
	defer mysql.PutScanner(scanner)
	var skeleton strings.Builder
	depth, last, copied, start := 0, 0, 0, 0
	for {
		token, _ := scanner.Scan()
		switch token {
		case int('('):
			if depth == 1 && last == mysql.AS {
				start = scanner.Pos
			}
			depth++
		case int(')'):
			depth--
			if depth == 1 && start != 0 {
				skeleton.WriteString(sql[copied:start])
				skeleton.WriteString("NULL")
				copied, start = scanner.Pos-1, 0
			}
			if depth == 0 && copied != 0 {
				skeleton.WriteString(sql[copied:])
				return skeleton.String()
			}
		default:
			if token <= 0 || token == mysql.LEX_ERROR {
				return ""
			}
		}
		last = token
	}
}

// CREATE LIKE in older builds persisted a partition skeleton without the
// checks it had already installed in the catalog. Render from the complete
// structured list when present. SQL-only legacy tables keep their parsed CHECKs.
func restorePartitionChecks(ctx context.Context, stmt *tree.CreateTable, checks []*plan.CheckDef) error {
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
	return tree.StringWithOpts(
		stmt,
		dialect.MYSQL,
		tree.WithQuoteIdentifier(),
		tree.WithSingleQuoteString(),
		tree.WithReplayableComparisonOps(),
	)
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
				return
			case *plan.Expr_F:
				resetPosWithRowID(e.F.Args[i])
			}
		}
	}
}
