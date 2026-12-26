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

package partitionservice_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/partitionservice"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
)

type repartitionPlanner struct {
	sqlplan.CompilerContext
	ctx    context.Context
	tables map[string]*plan.TableDef
}

func (p repartitionPlanner) GetContext() context.Context { return p.ctx }

func (p repartitionPlanner) Resolve(db, name string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	if table := p.tables[name]; table != nil {
		return &plan.ObjectRef{SchemaName: db, ObjName: name, Obj: int64(table.TblId)}, sqlplan.DeepCopyTableDef(table, true), nil
	}
	return p.CompilerContext.Resolve(db, name, snapshot)
}

func TestRepartitionReleasedGeneratedRows(t *testing.T) {
	for _, partitionBy := range []string{"hash", "key"} {
		t.Run(partitionBy, func(t *testing.T) {
			ctx := repartitionPlanner{
				CompilerContext: sqlplan.NewMockOptimizer(false).CurrentContext(),
				ctx:             t.Context(), tables: make(map[string]*plan.TableDef),
			}
			build := func(text string, opts executor.StatementOption) *plan.TableDef {
				t.Helper()
				stmt, err := mysql.ParseOne(t.Context(), text, 1)
				require.NoError(t, err)
				defer stmt.Free()
				create := stmt.(*tree.CreateTable)
				create.InheritedTableDefault = opts.InheritedTableDefault()
				create.InheritedGenerated = opts.InheritedGenerated()
				create.InheritedDefaults = opts.InheritedDefaults()
				create.InheritedChecks = opts.InheritedChecks()
				built, err := sqlplan.BuildPlan(ctx, create, false)
				require.NoError(t, err)
				def := built.GetDdl().GetCreateTable().GetTableDef()
				def.Createsql = built.GetDdl().GetCreateTable().RawSQL
				return def
			}
			const columns = " (id int primary key, g date as (str_to_date(`raw value`, '%Y-%m-%d %j')) stored, `raw value` varchar(64))"
			suffix := " partition by " + partitionBy + "(id) partitions "
			source := build("create table src"+columns+suffix+"2", executor.StatementOption{})
			source.DbName, source.TblId = "tpch", 41
			source.DefaultCharset = types.EnumCollationGeneralCI
			freshReplay, err := partitionservice.ParsePartitionCreateForTest(t.Context(), source, sqlplan.ValidatePartitionGeneratedDeclarations)
			require.NoError(t, err)
			freshReplay.Free()
			generated := source.Cols[1].GeneratedCol
			generated.OriginString = "str_to_date(raw value, '%Y-%m-%d %j')"
			call := generated.Expr.GetF()
			for fid, _ := function.DecodeOverloadID(call.GetFunc().GetObj()); fid != function.STR_TO_DATE; fid, _ = function.DecodeOverloadID(call.GetFunc().GetObj()) {
				require.NotNil(t, call)
				call = call.Args[0].GetF()
			}
			call.Args[2].Expr = &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}
			sourcePlan := source.Cols[1].GeneratedCol.Expr

			// Plan the replacement and child using the same statement options as storage.
			replay, err := partitionservice.ParsePartitionCreateForTest(t.Context(), source, sqlplan.ValidatePartitionGeneratedDeclarations)
			require.NoError(t, err)
			defer replay.Free()
			require.Contains(t, replay.InheritedGenerated["g"].SQL, "`raw value`")
			opts := partitionservice.PartitionCreateOptionsForTest(replay, executor.StatementOption{})
			replacementSQL := tree.StringWithOpts(replay, dialect.MYSQL, tree.WithQuoteIdentifier(), tree.WithSingleQuoteString())
			replacementSQL = strings.Replace(replacementSQL, "`src`", "`dst`", 1)
			replacementSQL = strings.Replace(replacementSQL, "partitions 2", "partitions 4", 1)
			replacement := build(replacementSQL, opts)
			replacement.DbName, replacement.TblId = "tpch", 42
			physical, err := partitionservice.ParsePartitionCreateForTest(t.Context(), replacement, sqlplan.ValidatePartitionGeneratedDeclarations)
			require.NoError(t, err)
			defer physical.Free()
			childSQL := partitionservice.PartitionTableCreateSQLForTest(physical, partition.Partition{PartitionTableName: "child"})
			child := build(childSQL, partitionservice.PartitionCreateOptionsForTest(physical, executor.StatementOption{}))
			for _, target := range []*plan.TableDef{replacement, child} {
				require.Equal(t, source.DefaultCharset, target.DefaultCharset)
				require.True(t, proto.Equal(sourcePlan, target.Cols[1].GeneratedCol.Expr))
			}
			fresh := build("create table fresh"+columns, executor.StatementOption{})

			proc := testutil.NewProcess(t)
			defer proc.Free()
			row := batch.NewWithSize(3)
			defer row.Clean(proc.Mp())
			row.SetRowCount(1)
			row.Vecs[0], err = vector.NewConstFixed(types.T_int32.ToType(), int32(1), 1, proc.Mp())
			require.NoError(t, err)
			row.Vecs[2], err = vector.NewConstBytes(types.T_varchar.ToType(), []byte("2024-02-20 060"), 1, proc.Mp())
			require.NoError(t, err)
			stored := types.DateFromCalendar(2024, 2, 20)
			row.Vecs[1], err = vector.NewConstFixed(types.T_date.ToType(), stored, 1, proc.Mp())
			require.NoError(t, err)
			for _, tc := range []struct {
				expr *plan.Expr
				want string
			}{
				{sourcePlan, "2024-02-20"},
				{replacement.Cols[1].GeneratedCol.Expr, "2024-02-20"},
				{fresh.Cols[1].GeneratedCol.Expr, "2024-02-29"},
			} {
				eval, err := colexec.NewExpressionExecutor(proc, tc.expr)
				require.NoError(t, err)
				defer eval.Free()
				out, err := eval.Eval(proc, []*batch.Batch{row}, nil)
				require.NoError(t, err)
				require.Equal(t, tc.want, vector.GetFixedAtWithTypeCheck[types.Date](out, 0).String())
			}

			ctx.tables["src"], ctx.tables["dst"] = source, replacement
			sql, copyOpts := partitionservice.RepartitionCopyStatementForTest(source, "dst")
			require.Equal(t, "insert into `dst` (`id`, `g`, `raw value`) select `id`, `g`, `raw value` from `src`", sql)
			ctx.ctx = context.WithValue(t.Context(), defines.InternalInsertOptionsKey{}, copyOpts.InternalInsertOptions())
			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			copyPlan, err := sqlplan.BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			// The optimized copy reads the generated image from the source scan.
			found := false
			for _, node := range copyPlan.GetQuery().Nodes {
				for _, expr := range node.ProjectList {
					require.NotContains(t, expr.String(), "str_to_date")
				}
				if node.NodeType != plan.Node_TABLE_SCAN || node.ObjRef.GetObjName() != "src" {
					continue
				}
				for _, col := range node.TableDef.Cols {
					found = found || col.Name == "g"
				}
			}
			require.True(t, found)

			bad := sqlplan.DeepCopyTableDef(source, true)
			bad.Cols[1].GeneratedCol.Expr = &plan.Expr{Typ: plan.Type{Id: int32(types.T_date)}, Expr: &plan.Expr_Lit{Lit: &plan.Literal{Isnull: true}}}
			_, err = partitionservice.ParsePartitionCreateForTest(t.Context(), bad, sqlplan.ValidatePartitionGeneratedDeclarations)
			require.ErrorContains(t, err, "cannot prove the saved declaration")
		})
	}
}

// Keep replay local to the planner fixture. A second txn client would
// replace the mock optimizer's service runtime and its SQL executor.
type visibilityReplayTxn struct {
	client.TxnOperator
	cache sync.Map
}

func (op *visibilityReplayTxn) Set(key string, value any)  { op.cache.Store(key, value) }
func (op *visibilityReplayTxn) Get(key string) (any, bool) { return op.cache.Load(key) }
func (op *visibilityReplayTxn) Delete(key string)          { op.cache.Delete(key) }

type visibilityReplayRelation struct {
	engine.Relation
	def *plan.TableDef
}

func (r visibilityReplayRelation) GetTableDef(context.Context) *plan.TableDef { return r.def }
func (r visibilityReplayRelation) GetTableIdentity() defines.TableIdentity {
	return defines.TableIdentity{}
}

type visibilityReplayEngine struct {
	engine.Engine
	t   *testing.T
	txn client.TxnOperator
	def *plan.TableDef
}

func (e visibilityReplayEngine) GetRelationById(ctx context.Context, txn client.TxnOperator, id uint64) (string, string, engine.Relation, error) {
	require.Same(e.t, e.txn, txn)
	require.Equal(e.t, e.def.TblId, id)
	account, err := defines.GetAccountId(ctx)
	require.NoError(e.t, err)
	require.EqualValues(e.t, 7, account)
	return e.def.DbName, e.def.Name, visibilityReplayRelation{def: e.def}, nil
}

type visibilityReplayExecutor struct {
	executor.SQLExecutor
	t   *testing.T
	txn *visibilityReplayTxnExecutor
}

func (e visibilityReplayExecutor) ExecTxn(_ context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
	require.True(e.t, opts.HasAccountID())
	require.EqualValues(e.t, 7, opts.AccountID())
	require.Same(e.t, e.txn.txn, opts.Txn())
	return fn(e.txn)
}

type visibilityReplayTxnExecutor struct {
	executor.TxnExecutor
	t          *testing.T
	txn        client.TxnOperator
	tableID    uint64
	childCount uint64
	invisible  []string
	statements []string
	createOpts executor.StatementOption
	onCreate   func(string, executor.StatementOption)
}

func (e *visibilityReplayTxnExecutor) Txn() client.TxnOperator { return e.txn }
func (e *visibilityReplayTxnExecutor) Use(string)              {}

func (e *visibilityReplayTxnExecutor) Exec(sql string, opts executor.StatementOption) (executor.Result, error) {
	e.statements = append(e.statements, sql)
	if strings.HasPrefix(strings.ToLower(sql), "create table") {
		e.createOpts = opts
		if e.onCreate != nil {
			e.onCreate(sql, opts)
		}
	}
	// A successful child CREATE must resolve to a distinct physical ID.
	if strings.HasPrefix(sql, "select rel_id from mo_catalog.mo_tables ") {
		require.True(e.t, opts.HasParams())
		mp := mpool.MustNewZero()
		e.t.Cleanup(func() { mpool.DeleteMPool(mp) })
		e.childCount++
		return partitionservice.NewUint64ScalarResultForTest(e.t, mp, e.tableID+e.childCount), nil
	}
	query := fmt.Sprintf("select distinct name from mo_catalog.mo_indexes where table_id = %d and is_visible = 0", e.tableID)
	if strings.Contains(sql, "set partition_count =") {
		return executor.Result{AffectedRows: 1}, nil
	}
	if sql != query {
		return executor.Result{}, nil
	}
	require.Len(e.t, e.statements, 1)
	mp := mpool.MustNewZero()
	rows := batch.NewWithSize(1)
	rows.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
	for _, name := range e.invisible {
		if err := vector.AppendBytes(rows.Vecs[0], []byte(name), false, mp); err != nil {
			rows.Clean(mp)
			return executor.Result{}, err
		}
	}
	rows.SetRowCount(len(e.invisible))
	return executor.Result{Batches: []*batch.Batch{rows}, Mp: mp}, nil
}

// Drive the count planner with catalog text, then bind storage's replacement
// and child. A submitted CREATE would never contain the released bare keyword.
func TestRepartitionResizeReplay(t *testing.T) {
	for _, tc := range []struct {
		method, cluster string
		legacy          bool
	}{
		{"hash", "v", true},
		{"linear hash", "`select`, v", false},
		{"key", "`select`, v", true},
		{"linear key", "v", false},
	} {
		for _, action := range []struct {
			sql   string
			count uint64
		}{{"add partition partitions 2", 6}, {"coalesce partition 1", 3}} {
			t.Run(tc.method+"/"+action.sql, func(t *testing.T) {
				ctx := defines.AttachAccountId(t.Context(), 7)
				planner := repartitionPlanner{CompilerContext: sqlplan.NewMockOptimizer(false).CurrentContext(), ctx: ctx, tables: make(map[string]*plan.TableDef)}
				parse := func(text string) tree.Statement {
					t.Helper()
					stmt, err := mysql.ParseOne(ctx, text, 1)
					require.NoError(t, err, text)
					t.Cleanup(stmt.Free)
					return stmt
				}
				build := func(stmt *tree.CreateTable, opts executor.StatementOption) *plan.CreateTable {
					t.Helper()
					stmt.InheritedEnumSetTypes = opts.InheritedEnumSetTypes()
					stmt.InheritedGenerated = opts.InheritedGenerated()
					stmt.InheritedChecks = opts.InheritedChecks()
					stmt.InheritedDefaults = opts.InheritedDefaults()
					stmt.InheritedTableDefault = opts.InheritedTableDefault()
					built, err := sqlplan.BuildPlan(planner, stmt, false)
					require.NoError(t, err)
					return built.GetDdl().GetCreateTable()
				}
				const prefix = "create table src (id int, `select` int, g int as (coalesce(`select`, 7)) stored, v int default 8, constraint ck check (id > 0)"
				suffix := ") comment='keep' partition by " + tc.method + "(id) partitions 4 cluster by (" + tc.cluster + ")"
				source := build(parse(prefix+", index ix(v)"+suffix).(*tree.CreateTable), executor.StatementOption{}).TableDef
				source.DbName, source.TblId = "tpch", 41
				source.Createsql = prefix + ", index stale(id)" + suffix
				if tc.legacy {
					source.Createsql = strings.Replace(source.Createsql, "coalesce(`select`", "coalesce(SELECT", 1)
					source.Cols[2].GeneratedCol.OriginString = "coalesce(SELECT, 7)"
					_, err := mysql.ParseOne(ctx, source.Createsql, 1)
					require.Error(t, err)
				}
				planner.tables["src"] = source
				alter := parse("alter table src " + action.sql)
				built, err := sqlplan.BuildPlan(planner, alter, false)
				require.NoError(t, err)
				raw := built.GetDdl().GetAlterTable().RawSQL
				options := parse(raw).(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionRedefinePartitionClause).PartitionOption
				require.Equal(t, action.count, options.PartBy.Num)
				txn := &visibilityReplayTxn{}
				exec := &visibilityReplayTxnExecutor{t: t, txn: txn, tableID: source.TblId, invisible: []string{"ix"}}
				store := partitionservice.NewStorage("test", visibilityReplayExecutor{t: t, txn: exec},
					visibilityReplayEngine{t: t, txn: txn, def: source}, sqlplan.ValidatePartitionGeneratedDeclarations)
				require.NoError(t, store.Redefine(ctx, source.TblId, options, txn))
				require.Len(t, exec.statements, 5)
				require.Contains(t, exec.statements[0], "mo_catalog.mo_indexes")
				parent := parse(exec.statements[1]).(*tree.CreateTable)
				require.Equal(t, action.count, parent.PartitionOption.PartBy.Num)
				require.Len(t, parent.Options, 1)
				replacement := build(parent, exec.createOpts)
				check := func(target *plan.TableDef) {
					t.Helper()
					require.NotNil(t, target.ClusterBy)
					require.Equal(t, source.ClusterBy.Name, target.ClusterBy.Name)
					require.Equal(t, source.Cols[3].Default.OriginString, target.Cols[3].Default.OriginString)
					require.True(t, proto.Equal(source.Cols[2].GeneratedCol.Expr, target.Cols[2].GeneratedCol.Expr))
					require.Len(t, target.Checks, 1)
					require.True(t, proto.Equal(source.Checks[0].Check, target.Checks[0].Check))
					require.Len(t, target.Indexes, 1)
					require.Equal(t, "ix", target.Indexes[0].IndexName)
					require.False(t, target.Indexes[0].Visible)
				}
				def := replacement.TableDef
				check(def)
				def.DbName, def.TblId = source.DbName, 42

				// Match compile.createTable: only RawSQL crosses this parse.
				// Service.Create must validate it and derive new child options.
				fresh := parse(replacement.RawSQL).(*tree.CreateTable)
				require.Empty(t, fresh.InheritedGenerated)
				require.Equal(t, action.count, fresh.PartitionOption.PartBy.Num)
				children := make(map[string]bool)
				exec.onCreate = func(sql string, opts executor.StatementOption) {
					require.False(t, partitionservice.PartitionCreated(txn, def.TblId))
					child := parse(sql).(*tree.CreateTable)
					require.Nil(t, child.PartitionOption)
					require.Contains(t, sql, "keep")
					require.False(t, opts.InheritedGenerated()["g"].AllowPlaceholder)
					require.Same(t, def.Cols[2], opts.InheritedGenerated()["g"].ResultColumn)
					check(build(child, opts).TableDef)
					children[string(child.Table.ObjectName)] = true
				}
				physical := partitionservice.NewStorage("test", visibilityReplayExecutor{t: t, txn: exec},
					visibilityReplayEngine{t: t, txn: txn, def: def}, sqlplan.ValidatePartitionGeneratedDeclarations)
				service := partitionservice.NewService(partitionservice.Config{}, physical)
				require.NoError(t, service.Create(ctx, def.TblId, fresh, txn))
				require.True(t, partitionservice.PartitionCreated(txn, def.TblId))
				require.Len(t, children, int(action.count))
				if tc.legacy {
					// The intermediate NULL is valid only with its private marker.
					unmarked := parse(exec.statements[1]).(*tree.CreateTable)
					require.ErrorContains(t, service.Create(ctx, def.TblId, unmarked, txn), "cannot prove the saved declaration")
				}
				source.Createsql = strings.Replace(source.Createsql, "partitions 4", "partitions invalid", 1)
				_, err = sqlplan.BuildPlan(planner, parse("alter table src "+action.sql), false)
				require.Error(t, err)
			})
		}
	}
}

func TestRepartitionReconcilesCatalogIndexes(t *testing.T) {
	for _, method := range []string{"hash", "key"} {
		t.Run(method, func(t *testing.T) {
			for _, tc := range []struct {
				name, saved, live string
				invisible         []string
				corrupt           bool
			}{
				{"post-create unique", "", ", unique key ux(id,v)", []string{"ux"}, false},
				{"post-create secondary", "", ", index ix(v)", nil, false},
				{"drop one", ", index ix(v), index iy(n)", ", index iy(n)", nil, false},
				{"drop sole", ", index ix(v)", "", nil, false},
				{"drop inline unique", " unique", "", nil, false},
				{"reused name", ", index ix(n, id)", ", unique key ix(id,v)", nil, false},
				{"reused secondary name", ", index ix(n, id)", ", index ix(v, n)", nil, false},
				{"visibility both ways", ", unique key ux(id,v) invisible, index ix(v)", ", unique key ux(id,v), index ix(v)", []string{"IX"}, false},
				{"prefix and order", "", ", index `ix name`(s(3) desc, v) comment 'it''s an index'", nil, false},
				{"master index", ", index ix using master(s)", ", index ix using master(s)", nil, false},
				{"fulltext index", "", ", fulltext ix(s) with parser ngram", []string{"ix"}, false},
				{"invalid parts fail closed", "", ", unique key ux(id,v)", nil, true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx := defines.AttachAccountId(t.Context(), 7)
					planner := sqlplan.NewMockOptimizer(false).CurrentContext()
					parse := func(ddl string) *tree.CreateTable {
						t.Helper()
						stmt, err := mysql.ParseOne(ctx, ddl, 1)
						require.NoError(t, err)
						t.Cleanup(stmt.Free)
						return stmt.(*tree.CreateTable)
					}
					build := func(stmt *tree.CreateTable) *plan.TableDef {
						t.Helper()
						built, err := sqlplan.BuildPlan(planner, stmt, false)
						require.NoError(t, err)
						return built.GetDdl().GetCreateTable().GetTableDef()
					}
					const base = "create table src (id int primary key, v int, s varchar(8), n int"
					suffix := ") partition by " + method + "(id) partitions "
					source := build(parse(base + tc.live + suffix + "2"))
					source.Createsql, source.DbName, source.TblId = base+tc.saved+suffix+"2", "tpch", 41
					for _, index := range source.Indexes {
						index.Visible = false // Released protobuf fields can be unset.
					}
					if tc.corrupt {
						source.Indexes[0].Parts[1] = "missing"
					}
					txn := &visibilityReplayTxn{}
					txExec := &visibilityReplayTxnExecutor{t: t, txn: txn, tableID: source.TblId, invisible: tc.invisible}
					storage := partitionservice.NewStorage("test", visibilityReplayExecutor{t: t, txn: txExec},
						visibilityReplayEngine{t: t, txn: txn, def: source}, nil)
					options := parse(base + tc.live + suffix + "4").PartitionOption
					err := storage.Redefine(ctx, source.TblId, options, txn)
					if tc.corrupt {
						require.ErrorContains(t, err, "cannot reconstruct partition index 'ux'")
						require.Len(t, txExec.statements, 1) // No CREATE, data copy or replacement.
						return
					}
					require.NoError(t, err)
					createPos := 0
					if len(source.Indexes) > 0 {
						createPos = 1
						require.Contains(t, txExec.statements[0], "mo_catalog.mo_indexes")
					}
					require.Len(t, txExec.statements, createPos+4)
					parent := parse(txExec.statements[createPos])
					require.EqualValues(t, 4, parent.PartitionOption.PartBy.Num)
					child := partitionservice.PartitionTableCreateSQLForTest(parent, partition.Partition{PartitionTableName: "child"})
					for _, stmt := range []*tree.CreateTable{parent, parse(child)} {
						def := build(stmt)
						require.Len(t, def.Indexes, len(source.Indexes))
						for _, index := range def.Indexes {
							var original *plan.IndexDef
							for _, current := range source.Indexes {
								if current.IndexName == index.IndexName {
									original = current
									break
								}
							}
							require.NotNil(t, original, index.IndexName)
							require.Equal(t, original.Unique, index.Unique)
							require.Equal(t, original.IndexAlgo, index.IndexAlgo)
							require.Equal(t, original.Parts, index.Parts)
							require.Equal(t, original.Comment, index.Comment)
							require.Equal(t, original.IndexAlgoParams, index.IndexAlgoParams)
							visible := true
							for _, name := range tc.invisible {
								visible = visible && !strings.EqualFold(name, index.IndexName)
							}
							require.Equal(t, visible, index.Visible, index.IndexName)
						}
					}
				})
			}
		})
	}
}

func TestRepartitionIntegerCastReplay(t *testing.T) {
	for _, method := range []string{"hash", "key"} {
		t.Run(method, func(t *testing.T) {
			ctx := repartitionPlanner{CompilerContext: sqlplan.NewMockOptimizer(false).CurrentContext(), ctx: t.Context()}
			sql := "create table src (id int primary key,s varchar(8),s2 varchar(8),g bigint generated always as (cast(s as signed)) stored) partition by " + method + "(id) partitions 2"
			stmt, err := mysql.ParseOne(t.Context(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := sqlplan.BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			src := p.GetDdl().GetCreateTable().TableDef
			src.Createsql, src.DbName, src.TblId = sql, "tpch", 41
			gen := src.Cols[3].GeneratedCol
			call := gen.Expr.GetF()
			for call != nil && call.Func.Obj != function.EncodeOverloadID(function.CAST, 1) {
				call = call.Args[0].GetF()
			}
			require.NotNil(t, call)
			require.True(t, call.SyntaxExplicitCast)

			// Both released (SyntaxExplicitCast=false) and fresh (true) plans
			// prove and preserve their saved CAST provenance without upgrading
			// released definitions into diagnostics.
			for _, fresh := range []bool{false, true} {
				call.SyntaxExplicitCast = fresh
				replay, err := partitionservice.ParsePartitionCreateForTest(t.Context(), src, sqlplan.ValidatePartitionGeneratedDeclarations)
				require.NoError(t, err)
				defer replay.Free()
				require.True(t, proto.Equal(gen.Expr, replay.InheritedGenerated["g"].Expr))
				var replayedCast *plan.Function
				for cur := replay.InheritedGenerated["g"].Expr.GetF(); cur != nil; cur = cur.Args[0].GetF() {
					if cur.Func.Obj == function.EncodeOverloadID(function.CAST, 1) {
						replayedCast = cur
						break
					}
				}
				require.NotNil(t, replayedCast)
				require.Equal(t, fresh, replayedCast.SyntaxExplicitCast)
			}

			// Declaration proof remains sensitive to column identity, arguments, and overload.
			call.SyntaxExplicitCast = false
			origPos := call.Args[0].GetCol().ColPos
			call.Args[0].GetCol().ColPos = 2 // points at s2 instead of s
			_, err = partitionservice.ParsePartitionCreateForTest(t.Context(), src, sqlplan.ValidatePartitionGeneratedDeclarations)
			require.ErrorContains(t, err, "cannot prove")
			call.Args[0].GetCol().ColPos = origPos

			call.Func.Obj = function.EncodeOverloadID(function.CAST, 0)
			_, err = partitionservice.ParsePartitionCreateForTest(t.Context(), src, sqlplan.ValidatePartitionGeneratedDeclarations)
			require.ErrorContains(t, err, "cannot prove")
		})
	}
}

func TestRepartitionReleasedUnixTime(t *testing.T) {
	for _, method := range []string{"hash", "key"} {
		for _, input := range []string{"double", "decimal(20,6)"} {
			t.Run(method+"_"+input, func(t *testing.T) {
				ctx := defines.AttachAccountId(t.Context(), 7)
				compiler := sqlplan.NewMockOptimizer(false).CurrentContext()
				parse := func(sql string) *tree.CreateTable {
					t.Helper()
					stmt, err := mysql.ParseOne(ctx, sql, 1)
					require.NoError(t, err)
					t.Cleanup(stmt.Free)
					return stmt.(*tree.CreateTable)
				}
				build := func(stmt *tree.CreateTable, opts executor.StatementOption) *plan.TableDef {
					t.Helper()
					stmt.InheritedGenerated = opts.InheritedGenerated()
					stmt.InheritedTableDefault = opts.InheritedTableDefault()
					built, err := sqlplan.BuildPlan(compiler, stmt, false)
					require.NoError(t, err)
					return built.GetDdl().GetCreateTable().TableDef
				}
				sql := "create table src (id int primary key, `raw value` " + input +
					", g datetime(6) as (from_unixtime(`raw value`)) stored) partition by " + method + "(id) partitions "
				source := build(parse(sql+"2"), executor.StatementOption{})
				source.Createsql, source.DbName, source.TblId = sql+"2", "tpch", 41
				col := source.Cols[2]
				fresh := sqlplan.DeepCopyExpr(col.GeneratedCol.Expr)
				// Reconstruct the release independently of the replay binder. Both
				// sources used slot 2, with an implicit cast for DECIMAL and an
				// outer DATETIME(0) -> DATETIME(6) assignment.
				call := col.GeneratedCol.Expr
				call.Typ.Width, call.Typ.Scale = 0, 0
				call.GetF().Func.Obj = function.EncodeOverloadID(function.FROM_UNIXTIME, 2)
				if input != "double" {
					cast := call.GetF().Args[0]
					require.Equal(t, "cast", cast.GetF().Func.ObjName)
					cast.Typ = plan.Type{Id: int32(types.T_float64), Scale: 6}
					cast.GetF().Args[1].Typ = cast.Typ
				}
				saved, err := sqlplan.MakePlan2AssignmentCastExpr(ctx, call, col.Typ)
				require.NoError(t, err)
				col.GeneratedCol.Expr = saved
				col.GeneratedCol.OriginString = "from_unixtime(raw value)"

				proc := testutil.NewProcess(t)
				defer proc.Free()
				proc.GetSessionInfo().TimeZone = time.UTC
				row := batch.NewWithSize(2)
				defer row.Clean(proc.Mp())
				row.SetRowCount(1)
				if input == "double" {
					row.Vecs[1], err = vector.NewConstFixed(types.T_float64.ToType(), 32536771199.5, 1, proc.Mp())
				} else {
					val, parseErr := types.ParseDecimal128("32536771199.500000", 20, 6)
					require.NoError(t, parseErr)
					row.Vecs[1], err = vector.NewConstFixed(types.New(types.T_decimal128, 20, 6), val, 1, proc.Mp())
				}
				require.NoError(t, err)
				write := func(expr *plan.Expr, wantNull bool) {
					t.Helper()
					out, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{row})
					require.NoError(t, err)
					defer free()
					require.Equal(t, wantNull, out.IsNull(0))
					if !wantNull {
						require.Equal(t, "3001-01-18 23:59:59.500000", vector.GetFixedAtWithTypeCheck[types.Datetime](out, 0).String2(6))
					}
				}
				write(fresh, false)
				txn := &visibilityReplayTxn{}
				tx := &visibilityReplayTxnExecutor{t: t, txn: txn, tableID: source.TblId}
				var created int
				tx.onCreate = func(text string, opts executor.StatementOption) {
					require.Contains(t, opts.InheritedGenerated()["g"].SQL, "`raw value`")
					target := build(parse(text), opts)
					inherited := target.Cols[2].GeneratedCol.Expr
					require.True(t, proto.Equal(saved, inherited))
					write(inherited, true)
					created++
				}
				store := partitionservice.NewStorage("test", visibilityReplayExecutor{t: t, txn: tx},
					visibilityReplayEngine{t: t, txn: txn, def: source}, sqlplan.ValidatePartitionGeneratedDeclarations)
				require.NoError(t, store.Redefine(ctx, source.TblId, parse(sql+"4").PartitionOption, txn))
				require.Equal(t, 1, created)
				require.Contains(t, tx.statements[1], "select `id`, `raw value`, `g` from `src`")
				meta := partition.PartitionMetadata{TableID: source.TblId}
				added := []partition.Partition{{PartitionTableName: "child", Expr: &plan.Expr{}}}
				require.NoError(t, store.AddPartitions(ctx, source, meta, added, txn))
				require.Equal(t, 2, created)
				source.Createsql = strings.Replace(source.Createsql, "(`raw value`)", "(id)", 1)
				col.GeneratedCol.OriginString = "from_unixtime(id)"
				tx.statements = nil
				require.ErrorContains(t, store.AddPartitions(ctx, source, meta, added, txn), "cannot prove the saved declaration")
				require.Empty(t, tx.statements)
			})
		}
	}
}
