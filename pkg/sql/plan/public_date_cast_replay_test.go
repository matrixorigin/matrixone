// Copyright 2026 Matrix Origin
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

package plan

import (
	"context"
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

func requirePublicDateReplayRejection(t *testing.T, ctx CompilerContext, def *plan.TableDef, owner string) {
	t.Helper()
	before := proto.Clone(def).(*plan.TableDef)
	sql, stmt, parents, database, err := ConstructCreateTableSQLWithDependencies(ctx, def, nil)
	if stmt != nil {
		stmt.Free()
	}
	require.ErrorContains(t, err, owner)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	require.Empty(t, sql)
	require.Nil(t, stmt)
	require.Nil(t, parents)
	require.Nil(t, database)

	sql, stmt, err = ConstructCreateTableSQL(nil, def, nil, false, nil)
	if stmt != nil {
		stmt.Free()
	}
	require.ErrorContains(t, err, owner)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
	require.Empty(t, sql)
	require.Nil(t, stmt)
	require.True(t, proto.Equal(before, def))
}

func publicDateReplayRoundTrip(t *testing.T, ctx CompilerContext, def *plan.TableDef, withContext bool) *plan.TableDef {
	t.Helper()
	var sql string
	var stmt tree.Statement
	var err error
	if withContext {
		sql, stmt, _, _, err = ConstructCreateTableSQLWithDependencies(ctx, def, nil)
	} else {
		sql, stmt, err = ConstructCreateTableSQL(nil, def, nil, false, nil)
	}
	require.NoError(t, err)
	if stmt != nil {
		defer stmt.Free()
	}
	require.NotEmpty(t, sql)
	t.Logf("standalone SQL with-context=%t hex=%x", withContext, sql)
	return tableDumpDDLCreate(t, ctx, sql)
}

func TestPublicDateCastReplayCurrent(t *testing.T) {
	for _, tc := range []struct {
		name, ddl   string
		contextOnly bool
	}{
		{"direct compact", "create table t (id int primary key,d date default (cast(' 990101 ' as date)))", false},
		{"direct ordinary", "create table t (id int primary key,d date default (cast('19990101' as date)))", false},
		{"varchar compact target", "create table t (id int primary key,d varchar(20) default (cast('990101' as date)))", false},
		{"datetime compact target", "create table t (id int primary key,d datetime default (cast('990101' as date)))", true},
		{"int compact target", "create table t (id int primary key,d int default (cast('990101' as date)))", true},
		{"char compact target", "create table t (id int primary key,d char(20) default (cast('990101' as date)))", true},
		{"datetime ordinary target", "create table t (id int primary key,d datetime default (cast('19990101' as date)))", false},
		{"int ordinary target", "create table t (id int primary key,d int default (cast('19990101' as date)))", false},
		{"char ordinary target", "create table t (id int primary key,d char(20) default (cast('19990101' as date)))", false},
		{"direct invalid", "create table t (id int primary key,d date default (cast('010229' as date)))", false},
		{"literal text", "create table t (id int primary key,d varchar(60) default 'cast(''990101'' as date)')", false},
		{"varchar coerced integer", "create table t (id int primary key,d varchar(20) default (cast(990101 as date)))", false},
		{"varchar ordinary integer", "create table t (id int primary key,d varchar(20) default (cast(19990101 as date)))", false},
		{"datetime source", "create table t (id int primary key,d date default (cast(cast('1999-01-01 00:00:00' as datetime) as date)))", false},
		{"variables", "create table t (id int primary key,v varchar(64) default @@time_zone,w varchar(64) default (@@time_zone),z varchar(64) default '@@time_zone')", false},
		{"nested year", "create table t (id int primary key,d int default (year(cast('990101' as date))))", true},
		{"nested compact", "create table t (id int primary key,d date default (cast(concat('99','0101') as date)))", true},
		{"ordinary nested", "create table t (id int primary key,d int default (year(cast('1999-01-01' as date))))", false},
		{"bound default", "create table t (id int primary key,v varchar(12),d date default (cast(v as date)))", false},
		{"partially folded", "create table t (id int primary key,v varchar(12),d varchar(24) default (concat(v,cast('990101' as date))))", true},
		{"checks", "create table t (id int primary key,v varchar(12), constraint ck check (cast(v as date) is null),check (id > 0))", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			def := tableDumpDDLCreate(t, ctx, tc.ddl)
			withContexts := []bool{true}
			if !tc.contextOnly {
				withContexts = append(withContexts, false)
			}
			for _, withContext := range withContexts {
				rebuilt := publicDateReplayRoundTrip(t, ctx, def, withContext)
				for _, col := range def.Cols {
					if col.Default == nil || col.Default.Expr == nil {
						continue
					}
					got := tableDumpDDLColumn(t, rebuilt, col.Name).Default
					require.Equal(t, col.Default.NullAbility, got.NullAbility)
					require.Equal(t, isGeneratedExpressionDefault(col.Default), isGeneratedExpressionDefault(got))
					require.True(t, sameTableDumpBoundExpression(col.Default.Expr, got.Expr))
				}
				require.Len(t, rebuilt.Checks, len(def.Checks))
				for i, check := range def.Checks {
					require.Equal(t, check.Name, rebuilt.Checks[i].Name)
					require.True(t, sameTableDumpBoundExpression(check.Check, rebuilt.Checks[i].Check))
				}
			}
			if tc.contextOnly {
				sql, stmt, err := ConstructCreateTableSQL(nil, def, nil, false, nil)
				if stmt != nil {
					stmt.Free()
				}
				require.ErrorContains(t, err, "default for column d")
				require.Empty(t, sql)
				require.Nil(t, stmt)
			}
		})
	}
}

func TestPublicDateCastReplayLegacyBinding(t *testing.T) {
	// The legacy planner policy produces marked casts and allows column
	// references in DEFAULT on this binary. Release wire fixtures exercise
	// the independently produced v4.2.9 definitions.
	for _, tc := range []struct{ name, ddl, owner string }{
		{"marked CHECK", "create table t (v varchar(12),check (v is null or v <> ''),constraint ck check (cast(v as date) is null))", "CHECK constraint ck"},
		{"bound default", "create table t (v varchar(12), d date default (cast(v as date)))", "default for column d"},
		{"trimmed DEFAULT", "create table t (d date default (cast(' 990101 ' as date)))", "default for column d"},
		{"nested DEFAULT", "create table t (d int default (year(cast('990101' as date))))", "default for column d"},
		{"partially folded", "create table t (v varchar(12),d varchar(24) default (concat(v,cast('990101' as date))))", "default for column d"},
		{"varchar coerced integer", "create table t (d varchar(20) default (cast(990101 as date)))", "default for column d"},
		{"variable sibling", "create table t (d varchar(64) default (concat(@@time_zone,cast('990101' as date))))", "default for column d"},
		{"nested compact zero", "create table t (d date default (cast(concat('00','0000') as date)))", "default for column d"},
		{"mixed defaults", "create table t (p date default (cast('1999-01-01' as date)), d date default (cast('990101' as date)))", "default for column d"},
		{"datetime compact target", "create table t (d datetime default (cast('990101' as date)))", "default for column d"},
		{"int compact target", "create table t (d int default (cast('990101' as date)))", "default for column d"},
		{"char compact target", "create table t (d char(20) default (cast('990101' as date)))", "default for column d"},
		{"zero default", "create table t (d date default (cast('000000' as date)))", "default for column d"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := newTestCompiler(t, false)
			current := ctx.GetContext()
			ctx.SetContext(context.WithValue(current, dateCastBindingKey{}, dateCastBinding{legacy: true}))
			def := tableDumpDDLCreate(t, ctx, tc.ddl)
			ctx.SetContext(current)
			requirePublicDateReplayRejection(t, ctx, def, tc.owner)
			_, err := ConstructCreateTableSQLForDump(def)
			require.NoError(t, err)
		})
	}
}

func TestPublicDateCastReplayCheckFromCreateSQL(t *testing.T) {
	const ddl = "create table t (id int primary key, v varchar(12), check(id >= 0), constraint ck check (cast(v as date) is null))"
	ctx := newTestCompiler(t, false)
	def := tableDumpDDLCreate(t, ctx, ddl)
	def.Createsql = ddl
	def.Checks = nil
	requirePublicDateReplayRejection(t, ctx, def, "CHECK constraint ck")

	def.Createsql = "create table t (id int primary key, v varchar(12), check (id >= 0), check (cast('1999-01-01' as date) is not null))"
	rebuilt := publicDateReplayRoundTrip(t, ctx, def, false)
	require.Len(t, rebuilt.Checks, 2)

	def.Createsql = "create table t (id int primary key, v varchar(12), check (cast(v as date) is null))"
	requirePublicDateReplayRejection(t, ctx, def, "CHECK constraint #1")

	def.Createsql = ddl
	def.Checks = []*plan.CheckDef{nil, {OriginSql: "cast(v as date) is null"}}
	requirePublicDateReplayRejection(t, ctx, def, "CHECK constraint #2")
}

func TestPublicDateCastReplayNestedZeroModes(t *testing.T) {
	for _, mode := range []string{"STRICT_TRANS_TABLES", "STRICT_TRANS_TABLES,NO_ZERO_DATE"} {
		t.Run(mode, func(t *testing.T) {
			compiler := newTestCompiler(t, false)
			proc := compiler.GetProcess()
			proc.GetSessionInfo().SqlMode = mode
			resolve := proc.GetResolveVariableFunc()
			proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
				if name == "sql_mode" && system && !global {
					return mode, nil
				}
				if resolve != nil {
					return resolve(name, system, global)
				}
				return nil, nil
			})
			def := tableDumpDDLCreate(t, compiler, "create table t (d date default (cast(concat('00','0000') as date)))")
			requirePublicDateReplayRejection(t, compiler, def, "default for column d")
		})
	}
}
