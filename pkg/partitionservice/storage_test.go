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
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/storage/mem"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type memStorage struct {
	sync.RWMutex
	id          uint64
	committed   map[uint64]*partitionTable
	uncommitted map[uint64]*partitionTable
	kv          *mem.KV
}

func newMemPartitionStorage() PartitionStorage {
	s := &memStorage{
		id:          1000000,
		committed:   make(map[uint64]*partitionTable),
		uncommitted: make(map[uint64]*partitionTable),
		kv:          mem.NewKV(),
	}
	return s
}

func (s *memStorage) GetTableDef(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) (*plan.TableDef, error) {
	s.RLock()
	defer s.RUnlock()
	m, ok := s.committed[tableID]
	if ok {
		return m.def, nil
	}

	m, ok = s.uncommitted[tableID]
	if ok {
		return m.def, nil
	}
	return nil, moerr.NewNoSuchTableNoCtx("", fmt.Sprintf("%d", tableID))
}

func (s *memStorage) GetMetadata(
	ctx context.Context,
	tableID uint64,
	txnOp client.TxnOperator,
) (partition.PartitionMetadata, bool, error) {
	s.RLock()
	defer s.RUnlock()

	m, ok := s.committed[tableID]
	if ok {
		return m.metadata, true, nil
	}

	if txnOp != nil {
		m, ok = s.uncommitted[tableID]
		if ok {
			return m.metadata, true, nil
		}
	}

	return partition.PartitionMetadata{}, false, nil
}

func (s *memStorage) Create(
	ctx context.Context,
	def *plan.TableDef,
	stmt *tree.CreateTable,
	metadata partition.PartitionMetadata,
	txnOp client.TxnOperator,
) error {
	s.Lock()
	defer s.Unlock()

	for _, p := range metadata.Partitions {
		p.PartitionID = s.nextTableID()
		if v, ok := s.uncommitted[def.TblId]; !ok {
			s.uncommitted[def.TblId] = &partitionTable{
				metadata:   metadata,
				def:        def,
				partitions: []partition.Partition{p},
			}
		} else {
			v.metadata = metadata
			v.partitions = append(v.partitions, p)
		}
	}

	txnOp.AppendEventCallback(
		client.ClosedEvent,
		client.NewTxnEventCallback(
			func(ctx context.Context, txnOp client.TxnOperator, txn client.TxnEvent, cbdata any) error {
				s.Lock()
				defer s.Unlock()

				v, ok := s.uncommitted[def.TblId]
				if txn.Committed() {
					if ok {
						s.committed[def.TblId] = v
					}
				}
				delete(s.uncommitted, def.TblId)
				return nil
			}),
	)
	return nil
}

func (s *memStorage) Truncate(
	ctx context.Context,
	oldTableID uint64,
	newTableID uint64,
	txnOp client.TxnOperator,
) error {
	return nil
}

func (s *memStorage) Delete(
	ctx context.Context,
	metadata partition.PartitionMetadata,
	txnOp client.TxnOperator,
) error {
	table := metadata.TableID
	if txnOp == nil {
		delete(s.committed, table)
		return nil
	}

	txnOp.AppendEventCallback(
		client.ClosedEvent,
		client.NewTxnEventCallback(
			func(ctx context.Context, txnOp client.TxnOperator, txn client.TxnEvent, v any) error {
				s.Lock()
				defer s.Unlock()

				delete(s.uncommitted, table)
				if txn.Committed() {
					delete(s.committed, table)
				}
				return nil
			}),
	)
	return nil
}

func (s *memStorage) addUncommittedTable(
	def *plan.TableDef,
) {
	s.Lock()
	defer s.Unlock()

	s.uncommitted[def.TblId] = &partitionTable{
		def: def,
	}
}

func (s *memStorage) nextTableID() uint64 {
	return atomic.AddUint64(&s.id, 1)
}

func (s *memStorage) AddPartitions(
	ctx context.Context,
	def *plan.TableDef,
	metadata partition.PartitionMetadata,
	partitions []partition.Partition,
	txnOp client.TxnOperator,
) error {
	return nil
}

func (s *memStorage) DropPartitions(
	ctx context.Context,
	def *plan.TableDef,
	metadata partition.PartitionMetadata,
	partitions []string,
	txnOp client.TxnOperator,
) error {
	return nil
}

func (s *memStorage) TruncatePartitions(
	ctx context.Context,
	def *plan.TableDef,
	metadata partition.PartitionMetadata,
	partitions []string,
	txnOp client.TxnOperator,
) error {
	return nil
}

func (s *memStorage) Rename(
	ctx context.Context,
	def *plan.TableDef,
	oldName, newName string,
	metadata partition.PartitionMetadata,
	txnOp client.TxnOperator,
) error {
	return nil
}

func (s *memStorage) Redefine(
	ctx context.Context,
	tableID uint64,
	options *tree.PartitionOption,
	txnOp client.TxnOperator,
) error {
	return nil
}

type partitionTable struct {
	metadata   partition.PartitionMetadata
	def        *plan.TableDef
	partitions []partition.Partition
}

func TestGetPartitionTableCreateSQL(t *testing.T) {
	str := getPartitionTableCreateSQL(
		getCreateTableStatement(
			t,
			"create table t(a int) partition by hash(a) partitions 5",
		),
		partition.Partition{
			Name:               "p1",
			PartitionTableName: "test_p1",
		},
	)
	require.Equal(t, "create table `test_p1` (`a` int)", str)
}

func TestPartitionCreatePreservesReleasedEnumMembers(t *testing.T) {
	legacy := plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,c"}
	setType := plan.Type{Id: int32(types.T_uint64), Enumvalues: "b,a"}
	bound := &plan.Default{Expr: &plan.Expr{Typ: setType}, OriginString: "'missing'"}
	def := &plan.TableDef{
		Createsql: "create table t (id int, e enum('a,b','c'), s set('b','a') default 'missing') partition by hash(id) partitions 2",
		Cols:      []*plan.ColDef{{Name: "e", Typ: legacy}, {Name: "s", Typ: setType, Default: bound}},
	}
	stmt, err := (&storage{}).parsePartitionCreate(t.Context(), def)
	require.NoError(t, err)
	defer stmt.Free()
	require.Equal(t, legacy, stmt.InheritedEnumSetTypes["e"])
	require.Equal(t, setType, stmt.InheritedEnumSetTypes["s"])
	require.Equal(t, bound, stmt.InheritedDefaults["s"])
	require.Equal(t, "create table `child` (`id` int, `e` enum('a','b','c'), `s` set('b','a') default 'missing')",
		getPartitionTableCreateSQL(stmt, partition.Partition{PartitionTableName: "child"}))
}

func TestPartitionCreatePreservesInheritedSchemaExpressions(t *testing.T) {
	const expr = "str_to_date(raw, '%Y-%m-%d %j')"
	bound := &plan.Expr{Typ: plan.Type{Id: int32(types.T_date)}}
	def := &plan.TableDef{
		Createsql: "create table t (raw varchar(64), g date as (" + expr + ") stored) partition by hash(raw) partitions 2",
		Cols:      []*plan.ColDef{{Name: "raw"}, {Name: "g", GeneratedCol: &plan.GeneratedCol{Expr: bound, OriginString: expr}}},
		Checks: []*plan.CheckDef{
			{Name: "a`b", Check: bound, OriginSql: expr + " is not null"},
			{Name: "__mo_chk_2", Check: bound, OriginSql: expr + " is not null"},
		},
	}
	stmt, err := (&storage{}).parsePartitionCreate(t.Context(), def)
	require.NoError(t, err)
	defer stmt.Free()
	require.Same(t, bound, stmt.InheritedChecks["a`b"].Expr)
	require.Same(t, bound, stmt.InheritedChecks["__mo_chk_2"].Expr)
	require.Same(t, bound, stmt.InheritedGenerated["g"].Expr)
	require.Equal(t, def.Cols, stmt.InheritedGenerated["g"].Columns)
	child := getCreateTableStatement(t, getPartitionTableCreateSQL(stmt, partition.Partition{PartitionTableName: "child"}))
	defer child.Free()
	require.Equal(t, "a`b", child.Defs[2].(*tree.CheckIndex).ConstraintSymbol)
	require.Equal(t, "__mo_chk_2", child.Defs[3].(*tree.CheckIndex).ConstraintSymbol)
}

func TestRepartitionCopyAllGeneratedColumns(t *testing.T) {
	const ddl = "create table t (g int as (1) stored) partition by hash(g) partitions 2"
	def := &plan.TableDef{
		Createsql: ddl,
		DbName:    "db", Name: "t",
		Cols: []*plan.ColDef{
			{Name: "g", GeneratedCol: &plan.GeneratedCol{OriginString: "1", IsStored: true}},
			{Name: "__mo_fake_pk_col", Hidden: true},
		},
	}
	stmt, err := (&storage{}).parsePartitionCreate(t.Context(), def)
	require.NoError(t, err)
	defer stmt.Free()
	require.NotNil(t, stmt.PartitionOption)

	sql, opts := repartitionCopyStatement(def, "tmp")
	require.Equal(t, "insert into `tmp` (`g`) select `g` from `t`", sql)
	require.True(t, opts.InternalInsertOptions().IsRepartitionTarget("db", "tmp"))
	require.False(t, opts.InternalInsertOptions().IsRepartitionTarget("db", "t"))
}

// These test entry points let an external test exercise the storage path with
// the production planner without an import cycle through process.
func ParsePartitionCreateForTest(
	ctx context.Context, def *plan.TableDef,
	validate func(context.Context, *plan.TableDef, *tree.CreateTable) error,
) (*tree.CreateTable, error) {
	return (&storage{validateGenerated: validate}).parsePartitionCreate(ctx, def)
}

var RepartitionCopyStatementForTest = repartitionCopyStatement
var PartitionTableCreateSQLForTest = getPartitionTableCreateSQL
var PartitionCreateOptionsForTest = partitionCreateOptions

func TestPartitionCreateUsesBoundLegacyGeneratedExpression(t *testing.T) {
	expr := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}
	def := &plan.TableDef{
		Createsql: "CREATE TABLE t (id INT PRIMARY KEY, `SELECT` INT, g INT AS (COALESCE(SELECT, 7)) STORED, CHECK (id > 0)) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (10))",
		Cols: []*plan.ColDef{
			{Name: "id"}, {Name: "select"},
			{Name: "g", GeneratedCol: &plan.GeneratedCol{Expr: expr, OriginString: "COALESCE(SELECT, 7)", IsStored: true}},
		},
	}
	stmt, err := (&storage{}).parsePartitionCreate(t.Context(), def)
	require.NoError(t, err)
	defer stmt.Free()
	require.NotNil(t, stmt.PartitionOption)
	require.Len(t, stmt.Defs, 4)
	require.Same(t, expr, stmt.InheritedGenerated["g"].Expr)
}

type repartitionTestRelation struct {
	engine.Relation
	def *plan.TableDef
}

func (r repartitionTestRelation) GetTableDef(context.Context) *plan.TableDef { return r.def }

func (r repartitionTestRelation) GetTableIdentity() defines.TableIdentity {
	return defines.TableIdentity{LogicalID: r.def.TblId}
}

type repartitionTestEngine struct {
	engine.Engine
	def *plan.TableDef
}

func (e repartitionTestEngine) GetRelationById(context.Context, client.TxnOperator, uint64) (string, string, engine.Relation, error) {
	return e.def.DbName, e.def.Name, repartitionTestRelation{def: e.def}, nil
}

type repartitionTestExecutor struct {
	executor.SQLExecutor
	run func(string, executor.StatementOption) (executor.Result, error)
}

func (e repartitionTestExecutor) ExecTxn(_ context.Context, run func(executor.TxnExecutor) error, _ executor.Options) error {
	return run(repartitionTestTxn{run: e.run})
}

type repartitionTestTxn struct {
	executor.TxnExecutor
	run func(string, executor.StatementOption) (executor.Result, error)
}

func (repartitionTestTxn) Use(string)              {}
func (repartitionTestTxn) Txn() client.TxnOperator { return nil }

func (e repartitionTestTxn) Exec(sql string, opts executor.StatementOption) (executor.Result, error) {
	return e.run(sql, opts)
}

// NewRepartitionStorageForTest shares the storage fixture with tests that import the SQL planner.
func NewRepartitionStorageForTest(def *plan.TableDef, run func(string, executor.StatementOption) (executor.Result, error)) PartitionStorage {
	return NewStorage("", repartitionTestExecutor{run: run}, repartitionTestEngine{def: def}, nil)
}

func TestRepartitionCopiesValidatedImages(t *testing.T) {
	for _, method := range []string{"hash", "key"} {
		t.Run(method, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), 0)
			bound := &plan.Expr{Typ: plan.Type{Id: int32(types.T_datetime), Scale: 6}}
			const gen = "convert_tz(ts,'+00:00','+00:00')"
			def := &plan.TableDef{
				TblId: 7, DbName: "db", Name: "p",
				Createsql: "create table p(id int primary key,ts timestamp(6),g datetime(6) as (" +
					gen + ") stored, constraint ck check(g=" + gen + ")) partition by " + method + "(id) partitions 2",
				Cols: []*plan.ColDef{{Name: "id"}, {Name: "ts"}, {
					Name: "g", GeneratedCol: &plan.GeneratedCol{Expr: bound, OriginString: gen, IsStored: true},
				}, {Name: "hidden", Hidden: true}},
				Checks: []*plan.CheckDef{{Name: "ck", Check: bound, OriginSql: "g=" + gen}},
			}
			newStmt := getCreateTableStatement(t, strings.Replace(def.Createsql, "partitions 2", "partitions 4", 1))
			defer newStmt.Free()
			for _, fail := range []bool{true, false} {
				t.Run(fmt.Sprintf("copy fails=%t", fail), func(t *testing.T) {
					reject := moerr.NewInternalError(ctx, "copy failure")
					var target string
					var calls []string
					s := NewRepartitionStorageForTest(def, func(sql string, opts executor.StatementOption) (executor.Result, error) {
						calls = append(calls, sql)
						switch len(calls) {
						case 1:
							stmt := getCreateTableStatement(t, sql)
							defer stmt.Free()
							target = string(stmt.Table.Name())
							require.Equal(t, uint64(4), stmt.PartitionOption.PartBy.Num)
							require.Same(t, bound, opts.InheritedGenerated()["g"].Expr)
							require.Same(t, bound, opts.InheritedChecks()["ck"].Expr)
						case 2:
							copy := opts.InternalInsertOptions()
							require.Equal(t, executor.InternalInsertRepartition, copy.Purpose)
							require.False(t, copy.IsCopyTarget("db", target))
							require.True(t, copy.IsRepartitionTarget("db", target))
							require.False(t, copy.IsRepartitionTarget("db", "p"))
							require.Nil(t, copy.DedupFor("db", target))
							require.Equal(t, "p", copy.RepartitionSource)
							require.Equal(t, "insert into `"+target+"` (`id`, `ts`, `g`) select `id`, `ts`, `g` from `p`", sql)
							if fail {
								return executor.Result{}, reject
							}
						default:
							require.Nil(t, opts.InternalInsertOptions())
						}
						return executor.Result{}, nil
					})
					err := s.Redefine(ctx, def.TblId, newStmt.PartitionOption, nil)
					if fail {
						require.ErrorIs(t, err, reject)
						require.Len(t, calls, 2)
						return
					}
					require.NoError(t, err)
					require.Len(t, calls, 4)
					require.Equal(t, "drop table `p`", calls[2])
					require.Equal(t, "rename table `"+target+"` to `p`", calls[3])
				})
			}
		})
	}
}

func TestPartitionCreateKeepsReplayableRegex(t *testing.T) {
	const ddl = "create table src (id int primary key, s varchar(8), g bool as (s regexp '^x') stored) partition by hash(id) partitions 2"
	stmt := getCreateTableStatement(t, ddl)
	defer stmt.Free()
	sql := getPartitionTableCreateSQL(stmt, partition.Partition{PartitionTableName: "child"})
	require.Contains(t, sql, "`s` regexp '^x'")
	child := getCreateTableStatement(t, sql)
	defer child.Free()
}

func TestPartitionRowIDOffsetsAllOperands(t *testing.T) {
	col := func(pos int32) *plan.Expr {
		return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}}
	}
	expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{col(0), col(1), col(0)}}}}
	data, err := expr.Marshal()
	require.NoError(t, err)
	shifted := getExprWithRowID(data)
	for i, arg := range shifted.GetF().Args {
		require.Equal(t, expr.GetF().Args[i].GetCol().ColPos+1, arg.GetCol().ColPos)
	}
}
