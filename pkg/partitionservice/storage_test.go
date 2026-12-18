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
	"sync"
	"sync/atomic"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/storage/mem"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	mockexecutor "github.com/matrixorigin/matrixone/pkg/util/executor/test"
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
	stmt, err := parsePartitionCreate(t.Context(), def)
	require.NoError(t, err)
	defer stmt.Free()
	require.Equal(t, legacy, stmt.InheritedEnumSetTypes["e"])
	require.Equal(t, setType, stmt.InheritedEnumSetTypes["s"])
	require.Equal(t, bound, stmt.InheritedDefaults["s"])
	require.Equal(t, "create table `child` (`id` int, `e` enum('a','b','c'), `s` set('b','a') default 'missing')",
		getPartitionTableCreateSQL(stmt, partition.Partition{PartitionTableName: "child"}))
}

func TestPartitionCreatePreservesCheckEnforcement(t *testing.T) {
	for _, method := range []string{"hash", "key"} {
		def := &plan.TableDef{
			Createsql: "create table t (id int, qty int check(qty < 10), constraint Qty_OK check(qty >= 0), constraint cap check(id > 0)) partition by " + method + "(id) partitions 2",
			Checks:    []*plan.CheckDef{{Name: "__mo_chk_1"}, {Name: "Qty_OK"}, {Name: "cap"}},
		}
		def.SetCheckEnforced("__mo_chk_1", false)
		def.SetCheckEnforced("Qty_OK", false)
		stmt, err := parsePartitionCreate(t.Context(), def)
		require.NoError(t, err)
		sql := getPartitionTableCreateSQL(stmt, partition.Partition{PartitionTableName: "target"})
		stmt.Free()
		target := getCreateTableStatement(t, sql)
		defer target.Free()
		require.False(t, target.Defs[1].(*tree.ColumnTableDef).Attributes[0].(*tree.AttributeCheckConstraint).Enforced)
		require.False(t, target.Defs[2].(*tree.CheckIndex).Enforced)
		require.True(t, target.Defs[3].(*tree.CheckIndex).Enforced)
		def.Checks[1].Name = "different"
		_, err = parsePartitionCreate(t.Context(), def)
		require.Error(t, err)
	}
}

func TestPartitionCreatePreservesQuotedBoundChecksAndGenerated(t *testing.T) {
	for _, method := range []string{"hash", "key"} {
		t.Run(method, func(t *testing.T) {
			const legacyCompress = int64(387) << 32
			bound := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Func: &plan.ObjectRef{Obj: legacyCompress, ObjName: "compress"}}}}
			def := &plan.TableDef{
				Createsql: "create table t (id int, s varchar(64) constraint `my check` check (compress(s) is not null), " +
					"g blob as (compress(s)) stored, constraint `a``b` check (compress(s) is not null)) partition by " + method + "(id) partitions 2",
				Cols: []*plan.ColDef{
					{Name: "id"}, {Name: "s"},
					{Name: "g", GeneratedCol: &plan.GeneratedCol{Expr: bound, OriginString: "compress(s)", IsStored: true}},
				},
				Checks: []*plan.CheckDef{
					{Name: "my check", Check: bound, OriginSql: "compress(s) is not null"},
					{Name: "a`b", Check: bound, OriginSql: "compress(s) is not null"},
				},
			}
			def.SetCheckEnforced("my check", false)
			stmt, err := parsePartitionCreate(t.Context(), def)
			require.NoError(t, err)
			defer stmt.Free()
			require.Equal(t, legacyCompress, stmt.InheritedChecks["my check"].Expr.GetF().Func.Obj)
			require.Equal(t, legacyCompress, stmt.InheritedChecks["a`b"].Expr.GetF().Func.Obj)
			require.Equal(t, legacyCompress, stmt.InheritedGenerated["g"].Expr.GetF().Func.Obj)
			require.Equal(t, def.Cols, stmt.InheritedGenerated["g"].Columns)
			sql := getPartitionTableCreateSQL(stmt, partition.Partition{PartitionTableName: "target"})
			reparsed := getCreateTableStatement(t, sql)
			defer reparsed.Free()
			inline := reparsed.Defs[1].(*tree.ColumnTableDef).Attributes[0].(*tree.AttributeCheckConstraint)
			require.Equal(t, "my check", inline.Name)
			require.False(t, inline.Enforced)
			require.Equal(t, "a`b", reparsed.Defs[3].(*tree.CheckIndex).ConstraintSymbol)

			// Exercise the replacement CREATE used by HASH/KEY growth.
			ctrl := gomock.NewController(t)
			sqlExec := mockexecutor.NewMockSQLExecutor(ctrl)
			txn := mockexecutor.NewMockTxnExecutor(ctrl)
			sqlExec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, run func(executor.TxnExecutor) error, _ executor.Options) error {
					return run(txn)
				},
			)
			txn.EXPECT().Txn().Return(nil)
			txn.EXPECT().Use(def.DbName)
			stop := errors.New("stop after checking the replacement CREATE")
			txn.EXPECT().Exec(gomock.Any(), gomock.Any()).DoAndReturn(
				func(sql string, opts executor.StatementOption) (executor.Result, error) {
					replacement := getCreateTableStatement(t, sql)
					defer replacement.Free()
					require.EqualValues(t, 4, replacement.PartitionOption.PartBy.Num)
					require.Same(t, bound, opts.InheritedChecks()["a`b"].Expr)
					require.Same(t, bound, opts.InheritedGenerated()["g"].Expr)
					return executor.Result{}, stop
				},
			)
			grown := getCreateTableStatement(t, "create table grown (id int) partition by "+method+"(id) partitions 4")
			defer grown.Free()
			store := NewStorage("", sqlExec, partitionRebuildEngine{rel: partitionRebuildRelation{def: def}})
			require.ErrorIs(t, store.Redefine(defines.AttachAccountId(t.Context(), 0), def.TblId, grown.PartitionOption, nil), stop)
		})
	}
}

type partitionRebuildEngine struct {
	engine.Engine
	rel engine.Relation
}

func (e partitionRebuildEngine) GetRelationById(context.Context, client.TxnOperator, uint64) (string, string, engine.Relation, error) {
	return "", "", e.rel, nil
}

type partitionRebuildRelation struct {
	engine.Relation
	def *plan.TableDef
}

func (r partitionRebuildRelation) GetTableDef(context.Context) *plan.TableDef { return r.def }

func (r partitionRebuildRelation) GetTableIdentity() defines.TableIdentity {
	return defines.TableIdentity{}
}

func TestRedefineGeneratedOnlyTable(t *testing.T) {
	ctrl := gomock.NewController(t)
	sqlExec := mockexecutor.NewMockSQLExecutor(ctrl)
	txn := mockexecutor.NewMockTxnExecutor(ctrl)
	sqlExec.EXPECT().ExecTxn(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, run func(executor.TxnExecutor) error, _ executor.Options) error {
			return run(txn)
		},
	)
	txn.EXPECT().Txn().Return(nil)
	def := &plan.TableDef{
		Name:      "g1",
		Createsql: "create table g1(g int as (1) stored) partition by hash(g) partitions 2",
		Cols: []*plan.ColDef{
			{Name: "g", GeneratedCol: &plan.GeneratedCol{IsStored: true, OriginString: "1"}},
			{Name: "__mo_rowid", Hidden: true},
		},
	}
	grown := getCreateTableStatement(t, "create table g1(g int as (1) stored) partition by hash(g) partitions 3")
	defer grown.Free()
	store := NewStorage("", sqlExec, partitionRebuildEngine{rel: partitionRebuildRelation{def: def}})
	err := store.Redefine(defines.AttachAccountId(t.Context(), 0), def.TblId, grown.PartitionOption, nil)
	require.ErrorContains(t, err, "repartitioning a table without writable columns")
}

func TestPartitionCreateUsesBoundLegacyGeneratedExpression(t *testing.T) {
	expr := &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1}}}
	def := &plan.TableDef{
		Createsql: "CREATE TABLE t (id INT PRIMARY KEY, `SELECT` INT, g INT AS (COALESCE(SELECT, 7)) STORED, CHECK (id > 0)) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (10))",
		Cols: []*plan.ColDef{
			{Name: "id"}, {Name: "select"},
			{Name: "g", GeneratedCol: &plan.GeneratedCol{Expr: expr, OriginString: "COALESCE(SELECT, 7)", IsStored: true}},
		},
	}
	stmt, err := parsePartitionCreate(t.Context(), def)
	require.NoError(t, err)
	defer stmt.Free()
	require.NotNil(t, stmt.PartitionOption)
	require.Len(t, stmt.Defs, 4)
	require.Same(t, expr, stmt.InheritedGenerated["g"].Expr)
}
