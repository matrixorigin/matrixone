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
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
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
	partitionDefs []*plan.PartitionDef,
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

func (r repartitionTestRelation) GetTableID(context.Context) uint64 { return r.def.TblId }

func (r repartitionTestRelation) GetTableIdentity() defines.TableIdentity {
	return defines.TableIdentity{LogicalID: r.def.TblId}
}

type repartitionTestDatabase struct {
	engine.Database
	tmpDef *plan.TableDef
}

func (d repartitionTestDatabase) Relation(context.Context, string, any) (engine.Relation, error) {
	return repartitionTestRelation{def: d.tmpDef}, nil
}

type repartitionTestEngine struct {
	engine.Engine
	def    *plan.TableDef
	tmpDef *plan.TableDef
}

func (e repartitionTestEngine) GetRelationById(context.Context, client.TxnOperator, uint64) (string, string, engine.Relation, error) {
	return e.def.DbName, e.def.Name, repartitionTestRelation{def: e.def}, nil
}

func (e repartitionTestEngine) Database(context.Context, string, client.TxnOperator) (engine.Database, error) {
	tmp := e.tmpDef
	if tmp == nil {
		copied := *e.def
		copied.TblId = e.def.TblId + 1000
		tmp = &copied
	}
	return repartitionTestDatabase{tmpDef: tmp}, nil
}

type repartitionEpochWorkspace struct {
	client.Workspace
	supported bool
}

func (w repartitionEpochWorkspace) SupportsAutoIncrEpochFence() bool { return w.supported }

type repartitionEpochTxn struct {
	client.TxnOperator
	supported bool
}

func (t repartitionEpochTxn) GetWorkspace() client.Workspace {
	return repartitionEpochWorkspace{supported: t.supported}
}

type repartitionTestIncrService struct {
	incrservice.AutoIncrementService
	setCalls     []repartitionSetOffsetCall
	discardCalls []uint64
	setErr       error
}

type repartitionSetOffsetCall struct {
	tableID uint64
	colName string
	offset  uint64
}

func (s *repartitionTestIncrService) SetOffset(_ context.Context, tableID uint64, colName string, offset uint64, _ client.TxnOperator) error {
	s.setCalls = append(s.setCalls, repartitionSetOffsetCall{
		tableID: tableID,
		colName: colName,
		offset:  offset,
	})
	return s.setErr
}

func (s *repartitionTestIncrService) DiscardOffsetReset(_ context.Context, tableID uint64, _ client.TxnOperator) error {
	s.discardCalls = append(s.discardCalls, tableID)
	return nil
}

type repartitionTestExecutor struct {
	executor.SQLExecutor
	run       func(string, executor.StatementOption) (executor.Result, error)
	execRun   func(string, executor.Options) (executor.Result, error)
	onExecTxn func(executor.Options)
	txnOp     client.TxnOperator
}

func (e repartitionTestExecutor) Exec(_ context.Context, sql string, opts executor.Options) (executor.Result, error) {
	if e.execRun != nil {
		return e.execRun(sql, opts)
	}
	return executor.Result{}, nil
}

func (e repartitionTestExecutor) ExecTxn(_ context.Context, run func(executor.TxnExecutor) error, opts executor.Options) error {
	if e.onExecTxn != nil {
		e.onExecTxn(opts)
	}
	return run(repartitionTestTxn{run: e.run, txnOp: e.txnOp})
}

type repartitionTestTxn struct {
	executor.TxnExecutor
	run   func(string, executor.StatementOption) (executor.Result, error)
	txnOp client.TxnOperator
}

func (repartitionTestTxn) Use(string) {}
func (e repartitionTestTxn) Txn() client.TxnOperator {
	if e.txnOp != nil {
		return e.txnOp
	}
	return repartitionEpochTxn{supported: true}
}

func (e repartitionTestTxn) Exec(sql string, opts executor.StatementOption) (executor.Result, error) {
	return e.run(sql, opts)
}

// NewRepartitionStorageForTest shares the storage fixture with tests that import the SQL planner.
func NewRepartitionStorageForTest(def *plan.TableDef, run func(string, executor.StatementOption) (executor.Result, error)) PartitionStorage {
	return &storage{
		exec: repartitionTestExecutor{run: run},
		eng:  repartitionTestEngine{def: def},
		incr: &repartitionTestIncrService{},
	}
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

func TestPartitionCreatePreservesCheckEnforcement(t *testing.T) {
	def := &plan.TableDef{
		Createsql: "create table t (id int, qty int check(qty < 10), constraint qty_ok check(qty >= 0)) partition by hash(id) partitions 2",
		Checks:    []*plan.CheckDef{{Name: "__mo_chk_1", OriginSql: "qty < 10"}, {Name: "qty_ok", OriginSql: "qty >= 0"}},
	}
	def.SetCheckEnforced("__mo_chk_1", false)
	stmt, err := (&storage{}).parsePartitionCreate(t.Context(), def)
	require.NoError(t, err)
	defer stmt.Free()
	sql := getPartitionTableCreateSQL(stmt, partition.Partition{PartitionTableName: "child"})
	require.Contains(t, strings.ToUpper(sql), "NOT ENFORCED")
	child := getCreateTableStatement(t, sql)
	defer child.Free()
	var states []bool
	for _, item := range child.Defs {
		if check, ok := item.(*tree.CheckIndex); ok {
			states = append(states, check.Enforced)
		}
	}
	require.Equal(t, []bool{false, true}, states)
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

func makeAutoIncrOffsetResult(t *testing.T, mp *mpool.MPool, colName string, colIdx int32, offset uint64) executor.Result {
	t.Helper()
	nameVec := vector.NewVec(types.T_varchar.ToType())
	require.NoError(t, vector.AppendBytes(nameVec, []byte(colName), false, mp))
	idxVec := vector.NewVec(types.T_int32.ToType())
	require.NoError(t, vector.AppendFixed(idxVec, colIdx, false, mp))
	offVec := vector.NewVec(types.T_uint64.ToType())
	require.NoError(t, vector.AppendFixed(offVec, offset, false, mp))
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = nameVec
	bat.Vecs[1] = idxVec
	bat.Vecs[2] = offVec
	bat.SetRowCount(1)
	return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
}

// NewUint64ScalarResultForTest builds a single-row catalog lookup for partition tests.
func NewUint64ScalarResultForTest(t *testing.T, mp *mpool.MPool, val uint64) executor.Result {
	t.Helper()
	vec := vector.NewVec(types.T_uint64.ToType())
	require.NoError(t, vector.AppendFixed(vec, val, false, mp))
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(1)
	return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}
}

func TestRedefineReconcilesAutoIncrement(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	newDef := func(typ types.T, seed uint64) (*plan.TableDef, *plan.TableDef, *tree.PartitionOption) {
		ddl := "create table p (id int primary key auto_increment, v int) partition by hash(id) partitions 2"
		if typ == types.T_int8 {
			ddl = "create table p (id tinyint primary key auto_increment, v int) partition by hash(id) partitions 2"
		}
		def := &plan.TableDef{
			TblId:          77,
			DbName:         "db",
			Name:           "p",
			Createsql:      ddl,
			AutoIncrOffset: seed,
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(typ), AutoIncr: true}},
				{Name: "v", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
		}
		tmpDef := *def
		tmpDef.TblId = 88
		stmt := getCreateTableStatement(t, strings.Replace(ddl, "partitions 2", "partitions 4", 1))
		t.Cleanup(stmt.Free)
		return def, &tmpDef, stmt.PartitionOption
	}

	t.Run("deleted highest ID and empty table preserve source offset", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			txnOff    uint64
			commitOff uint64
			copiedMax uint64
			seed      uint64
			typ       types.T
			want      uint64
		}{
			{"deleted highest", 42, 42, 2, 0, types.T_int32, 42},
			{"empty table", 17, 17, 0, 0, types.T_int32, 17},
			{"si committed allocate newer than txn snapshot", 0, 5000, 2, 0, types.T_int32, 5000},
			{"never inserted table seed", 0, 0, 0, 49, types.T_int32, 49},
			{"tinyint already at type limit clamped cleanly", 10000, 10000, 127, 0, types.T_int8, 127},
		} {
			t.Run(tc.name, func(t *testing.T) {
				def, tmpDef, opts := newDef(tc.typ, tc.seed)
				incr := &repartitionTestIncrService{}
				st := &storage{
					exec: repartitionTestExecutor{
						run: func(sql string, _ executor.StatementOption) (executor.Result, error) {
							switch {
							case strings.Contains(sql, "mo_increment_columns"):
								return makeAutoIncrOffsetResult(t, mp, "id", 0, tc.txnOff), nil
							case strings.HasPrefix(sql, "select cast(coalesce(max("):
								return NewUint64ScalarResultForTest(t, mp, tc.copiedMax), nil
							default:
								return executor.Result{}, nil
							}
						},
						execRun: func(sql string, _ executor.Options) (executor.Result, error) {
							require.Contains(t, sql, "mo_increment_columns")
							return makeAutoIncrOffsetResult(t, mp, "id", 0, tc.commitOff), nil
						},
					},
					eng:  repartitionTestEngine{def: def, tmpDef: tmpDef},
					incr: incr,
				}
				require.NoError(t, st.Redefine(ctx, def.TblId, opts, nil))
				require.Equal(t, []repartitionSetOffsetCall{{tableID: 88, colName: "id", offset: tc.want}}, incr.setCalls)
				require.Empty(t, incr.discardCalls)
			})
		}
	})

	t.Run("missing epoch fence fails closed before drop", func(t *testing.T) {
		def, tmpDef, opts := newDef(types.T_int32, 0)
		incr := &repartitionTestIncrService{}
		var dropped bool
		st := &storage{
			exec: repartitionTestExecutor{
				txnOp: repartitionEpochTxn{supported: false},
				run: func(sql string, _ executor.StatementOption) (executor.Result, error) {
					if strings.HasPrefix(sql, "drop table") {
						dropped = true
					}
					return executor.Result{}, nil
				},
			},
			eng:  repartitionTestEngine{def: def, tmpDef: tmpDef},
			incr: incr,
		}
		err := st.Redefine(ctx, def.TblId, opts, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got err=%v", err)
		require.False(t, dropped)
		require.Empty(t, incr.setCalls)
		require.Empty(t, incr.discardCalls)
	})

	t.Run("drop failure after SetOffset discards reset cache", func(t *testing.T) {
		def, tmpDef, opts := newDef(types.T_int32, 0)
		incr := &repartitionTestIncrService{}
		dropErr := moerr.NewInternalError(ctx, "drop failed")
		st := &storage{
			exec: repartitionTestExecutor{
				run: func(sql string, _ executor.StatementOption) (executor.Result, error) {
					switch {
					case strings.Contains(sql, "mo_increment_columns"):
						return makeAutoIncrOffsetResult(t, mp, "id", 0, 25), nil
					case strings.HasPrefix(sql, "select cast(coalesce(max("):
						return NewUint64ScalarResultForTest(t, mp, 2), nil
					case strings.HasPrefix(sql, "drop table"):
						return executor.Result{}, dropErr
					default:
						return executor.Result{}, nil
					}
				},
				execRun: func(sql string, _ executor.Options) (executor.Result, error) {
					return makeAutoIncrOffsetResult(t, mp, "id", 0, 25), nil
				},
			},
			eng:  repartitionTestEngine{def: def, tmpDef: tmpDef},
			incr: incr,
		}
		err := st.Redefine(ctx, def.TblId, opts, nil)
		require.ErrorIs(t, err, dropErr)
		require.Equal(t, []repartitionSetOffsetCall{{tableID: 88, colName: "id", offset: 25}}, incr.setCalls)
		require.Equal(t, []uint64{88}, incr.discardCalls)
	})

	t.Run("unresolved narrow reservation rejects before create or drop", func(t *testing.T) {
		def, tmpDef, opts := newDef(types.T_int8, 0)
		incr := &repartitionTestIncrService{}
		var created, dropped bool
		st := &storage{
			exec: repartitionTestExecutor{
				run: func(sql string, _ executor.StatementOption) (executor.Result, error) {
					switch {
					case strings.Contains(sql, "mo_increment_columns"):
						return makeAutoIncrOffsetResult(t, mp, "id", 0, 10000), nil
					case strings.HasPrefix(sql, "select cast(coalesce(max("):
						return NewUint64ScalarResultForTest(t, mp, 0), nil
					case strings.HasPrefix(strings.ToLower(sql), "create table"):
						created = true
					case strings.HasPrefix(strings.ToLower(sql), "drop table"):
						dropped = true
					}
					return executor.Result{}, nil
				},
				execRun: func(sql string, _ executor.Options) (executor.Result, error) {
					return makeAutoIncrOffsetResult(t, mp, "id", 0, 10000), nil
				},
			},
			eng:  repartitionTestEngine{def: def, tmpDef: tmpDef},
			incr: incr,
		}
		err := st.Redefine(ctx, def.TblId, opts, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got err=%v", err)
		require.Contains(t, err.Error(), "unresolved AUTO_INCREMENT reservation")
		require.False(t, created)
		require.False(t, dropped)
		require.Empty(t, incr.setCalls)
		require.Empty(t, incr.discardCalls)
	})
}

func TestRedefineRejectsInterleavedNarrowReservation(t *testing.T) {
	ctx, cancel := context.WithTimeoutCause(defines.AttachAccountId(t.Context(), 0), time.Minute, moerr.NewInternalErrorNoCtx("test"))
	defer cancel()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	runtime.SetupServiceBasedRuntime("cn-b", runtime.DefaultRuntime())
	runtime.SetupServiceBasedRuntime("cn-a", runtime.DefaultRuntime())

	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		store := incrservice.NewMemStore()
		cnB := incrservice.NewIncrService("cn-b", store, incrservice.Config{
			CountPerAllocate: 10000,
			LowCapacity:      100,
		})
		cnA := incrservice.NewIncrService("cn-a", store, incrservice.Config{
			CountPerAllocate: 30000,
			LowCapacity:      -1,
		})
		defer cnB.Close()
		defer cnA.Close()

		createTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		require.NoError(t, cnB.Create(ctx, 77, []incrservice.AutoColumn{{
			TableID:  77,
			ColName:  "id",
			ColIndex: 0,
			Offset:   0,
			Step:     1,
		}}, createTxn))
		require.NoError(t, createTxn.Commit(ctx))

		insert := func(s incrservice.AutoIncrementService, rows int) {
			vec := vector.NewVec(types.T_int16.ToType())
			defer vec.Free(mp)
			for i := 0; i < rows; i++ {
				require.NoError(t, vector.AppendFixed[int16](vec, 0, true, mp))
			}
			_, err := s.InsertValues(ctx, 77, 0, nil, []*vector.Vector{vec}, rows, 0)
			require.NoError(t, err)
		}

		// CN B consumes [1, 9900), leaving 101 > LowCapacity(100) so it has not
		// preallocated yet. CN A then reserves the foreign range [10001, 40001)
		// without issuing a value. CN B consumes its remaining 101 IDs, crossing
		// LowCapacity and preallocating [40001, 50001) without issuing above 10000.
		insert(cnB, 9899)
		_, err = cnA.CurrentValue(ctx, 77, "id")
		require.NoError(t, err)
		insert(cnB, 101)
		require.Eventually(t, func() bool {
			reclaimed, authoritative := incrservice.ReclaimUnusedOffset(cnB, 77, 0, "id", 0, 50000, nil)
			return reclaimed == 40000 && !authoritative
		}, 5*time.Second, 10*time.Millisecond)

		ddl := "create table p (id smallint primary key auto_increment, v int) partition by hash(id) partitions 2"
		def := &plan.TableDef{
			TblId:          77,
			DbName:         "db",
			Name:           "p",
			Createsql:      ddl,
			AutoIncrOffset: 0,
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int16), AutoIncr: true}},
				{Name: "v", Typ: plan.Type{Id: int32(types.T_int32)}},
			},
		}
		tmpDef := *def
		tmpDef.TblId = 88
		stmt := getCreateTableStatement(t, strings.Replace(ddl, "partitions 2", "partitions 4", 1))
		defer stmt.Free()

		readTxn, err := tc.New(ctx, timestamp.Timestamp{})
		require.NoError(t, err)
		defer readTxn.Rollback(ctx)
		wrappedTxn := repartitionEpochTxn{TxnOperator: readTxn, supported: true}
		var created, dropped bool
		st := &storage{
			exec: repartitionTestExecutor{
				txnOp: wrappedTxn,
				run: func(sql string, _ executor.StatementOption) (executor.Result, error) {
					switch {
					case strings.Contains(sql, "mo_increment_columns"):
						return makeAutoIncrOffsetResult(t, mp, "id", 0, 50000), nil
					case strings.HasPrefix(sql, "select cast(coalesce(max("):
						return NewUint64ScalarResultForTest(t, mp, 0), nil
					case strings.HasPrefix(strings.ToLower(sql), "create table"):
						created = true
					case strings.HasPrefix(strings.ToLower(sql), "drop table"):
						dropped = true
					}
					return executor.Result{}, nil
				},
				execRun: func(sql string, _ executor.Options) (executor.Result, error) {
					return makeAutoIncrOffsetResult(t, mp, "id", 0, 50000), nil
				},
			},
			eng:  repartitionTestEngine{def: def, tmpDef: &tmpDef},
			incr: cnB,
		}

		err = st.Redefine(ctx, def.TblId, stmt.PartitionOption, nil)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got err=%v", err)
		require.Contains(t, err.Error(), "unresolved AUTO_INCREMENT reservation")
		require.False(t, created)
		require.False(t, dropped)
	})
}

func TestPartitionDDLDropFailureStopsBeforeNextWrite(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	def := &plan.TableDef{TblId: 21}
	meta := partition.PartitionMetadata{TableID: 21, Partitions: []partition.Partition{
		{Name: "p0", PartitionID: 10, Position: 0, PartitionTableName: "a"},
		{Name: "p1", PartitionID: 11, Position: 1, PartitionTableName: "b"},
		{Name: "p2", PartitionID: 12, Position: 2, PartitionTableName: "c"},
	}}
	defs := []*plan.PartitionDef{{Def: &plan.Expr{}}}
	injected := moerr.NewInternalError(ctx, "injected catalog failure")
	for failure := 1; failure <= 5; failure++ {
		calls := 0
		st := &storage{exec: repartitionTestExecutor{run: func(sql string, opts executor.StatementOption) (executor.Result, error) {
			calls++
			switch calls {
			case 1:
				require.Contains(t, sql, "partition_id in (10,12)")
			case 2:
				require.Contains(t, sql, "partition_count = 1")
			case 3:
				require.Contains(t, sql, "partition_id = 11")
				require.True(t, opts.HasParams())
			case 4:
				require.Equal(t, "drop table `a`", sql)
			case 5:
				require.Equal(t, "drop table `c`", sql)
			}
			if calls == failure {
				return executor.Result{}, injected
			}
			if calls == 1 {
				return executor.Result{AffectedRows: 2}, nil
			}
			return executor.Result{AffectedRows: 1}, nil
		}}}
		err := st.DropPartitions(ctx, def, meta, []string{"P0", "p2"}, defs, nil)
		require.ErrorIs(t, err, injected)
		require.Equal(t, failure, calls)
		for i, p := range meta.Partitions {
			require.Equal(t, uint64(10+i), p.PartitionID)
			require.Equal(t, uint32(i), p.Position)
		}
	}
}

func TestStorageTruncatePartitionsSetsPartitionExtraAndUpdatesMetadata(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	const (
		parentID    = uint64(5001)
		newPartID   = uint64(6002)
		partTblName = "%!%p0%!%p1"
	)

	var capturedOpts executor.Options
	var executedSQL []string
	st := &storage{
		exec: repartitionTestExecutor{
			onExecTxn: func(opts executor.Options) {
				capturedOpts = opts
			},
			run: func(sql string, _ executor.StatementOption) (executor.Result, error) {
				executedSQL = append(executedSQL, sql)
				if strings.HasPrefix(sql, "select rel_id from mo_catalog.mo_tables") {
					return NewUint64ScalarResultForTest(t, mp, newPartID), nil
				}
				return executor.Result{AffectedRows: 1}, nil
			},
		},
	}

	def := &plan.TableDef{TblId: parentID, DbName: "db1", Name: "p1"}
	meta := partition.PartitionMetadata{
		TableID:      parentID,
		TableName:    "p1",
		DatabaseName: "db1",
		Partitions: []partition.Partition{
			{Name: "p0", PartitionTableName: partTblName, PartitionID: 5500},
		},
	}

	require.NoError(t, st.TruncatePartitions(ctx, def, meta, []string{"p0"}, nil))

	adjustFn := capturedOpts.AdjustTableExtraFunc()
	require.NotNil(t, adjustFn)
	extra := &api.SchemaExtra{}
	require.NoError(t, adjustFn(extra))
	require.True(t, features.IsPartition(extra.FeatureFlag))
	require.Equal(t, parentID, extra.ParentTableID)

	require.Len(t, executedSQL, 3)
	require.Equal(t, "truncate table `%!%p0%!%p1`", executedSQL[0])
	require.Contains(t, executedSQL[1], "select rel_id from mo_catalog.mo_tables")
	require.Contains(t, executedSQL[2], fmt.Sprintf("set partition_id = %d", newPartID))
	require.Contains(t, executedSQL[2], fmt.Sprintf("primary_table_id = %d", parentID))

	err := st.TruncatePartitions(ctx, def, meta, []string{"missing_part"}, nil)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrUnknownPartition))
}

func TestPartitionDDLValidateCatalogMutations(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	def := &plan.TableDef{TblId: 21, Name: "t"}
	meta := partition.PartitionMetadata{TableID: 21, TableName: "t", Partitions: []partition.Partition{
		{Name: "left", PartitionID: 2, PartitionTableName: "first"},
		{Name: "right", PartitionID: 3, PartitionTableName: "second", Position: 1},
	}}
	for _, fail := range []int{2, 3} {
		calls := 0
		st := &storage{exec: repartitionTestExecutor{run: func(q string, opts executor.StatementOption) (executor.Result, error) {
			calls++
			if calls == 3 {
				require.Contains(t, q, "partition_ordinal_position = 0")
				require.NotContains(t, q, "partition_expression", "a retained LIST predicate must stay byte-identical")
				require.False(t, opts.HasParams())
			}
			if calls == fail {
				return executor.Result{}, nil
			}
			return executor.Result{AffectedRows: 1}, nil
		}}}
		require.Error(t, st.DropPartitions(ctx, def, meta, []string{"left"}, []*plan.PartitionDef{{}}, nil))
		require.Equal(t, fail, calls)
	}
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	var statements []string
	st := &storage{exec: repartitionTestExecutor{run: func(q string, opts executor.StatementOption) (executor.Result, error) {
		statements = append(statements, q)
		if strings.HasPrefix(q, "select rel_id") {
			return NewUint64ScalarResultForTest(t, mp, 15), nil
		}
		return executor.Result{}, nil
	}}}
	require.Error(t, st.TruncatePartitions(ctx, def, meta, []string{"left", "right"}, nil))
	require.Len(t, statements, 3)
	require.Contains(t, statements[2], "where partition_id = 2 and primary_table_id = 21")
}

func TestPartitionDDLNumberedValidation(t *testing.T) {
	def := newTestTablePartitionDefine(1, []string{"a"}, []types.T{types.T_int32}, 2, partition.PartitionMethod_Hash)
	stmt := newTestHashOption(t, "a", 2)
	defer stmt.Free()
	opt := stmt.PartitionOption
	opt.Partitions = []*tree.Partition{tree.NewPartition("West", nil, nil, nil), tree.NewPartition("west", nil, nil, nil)}
	_, err := numberedPartitions(partition.PartitionMetadata{}, opt, def)
	require.Error(t, err)
	opt.PartBy.Num = 3
	_, err = numberedPartitions(partition.PartitionMetadata{}, opt, def)
	require.Error(t, err)
}
