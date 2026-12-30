// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/stretchr/testify/require"
)

func TestIntegerZerofillColumnDeclarations(t *testing.T) {
	for _, typ := range []string{
		"tinyint", "int1", "smallint", "int2",
		"int", "int4", "integer", "bigint", "int8",
	} {
		t.Run(typ, func(t *testing.T) {
			for _, attr := range []string{" zerofill", "(4) unsigned zerofill"} {
				opt := newTestOptimizer(t)
				_, err := buildSingleStmt(opt, t, "create table t(v "+typ+attr+")")
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%s: %v", attr, err)
				require.ErrorContains(t, err, "ZEROFILL for integer column 'v'")
			}
		})
	}
	for _, sql := range []string{
		"create table t(v int zerofill) as select 1 as v",
		"alter table t1 add column v int zerofill",
		"alter table t1 add column v int zerofill first, algorithm=copy",
		"alter table t1 modify column b int zerofill",
		"alter table t1 change column b v int zerofill",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := buildSingleStmt(newTestOptimizer(t), t, sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.ErrorContains(t, err, "ZEROFILL for integer column")
		})
	}
}

func TestIntegerZerofillV1DDLReplayKeepsOldStorage(t *testing.T) {
	for _, tc := range []struct {
		decl string
		oid  types.T
	}{
		{"int zerofill", types.T_int32},
		{"int(4) unsigned zerofill", types.T_uint32},
	} {
		t.Run(tc.decl, func(t *testing.T) {
			opt := newTestOptimizer(t)
			parent := opt.ctxt.GetContext()
			opt.ctxt.SetContext(WithTableDumpV1IntegerZerofillReplay(parent))
			sql := "create table t(v " + tc.decl + ")"
			built, err := buildSingleStmt(opt, t, sql)
			require.NoError(t, err)
			column := FindColumn(built.GetDdl().GetCreateTable().GetTableDef().Cols, "v")
			require.NotNil(t, column)
			require.Equal(t, int32(tc.oid), column.Typ.Id)
			require.Zero(t, column.Typ.NumericAttributes)

			// Background execution alone cannot enable archive replay, and the
			// archive context must not grant admission to the parent.
			opt.ctxt.SetContext(context.WithValue(parent, defines.InternalExecutorKey{}, true))
			_, err = buildSingleStmt(opt, t, sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
		})
	}
}

func TestIntegerZerofillDDLControlTypes(t *testing.T) {
	opt := newTestOptimizer(t)
	built, err := buildSingleStmt(opt, t, "create table t(s int, u int(4) unsigned, d decimal(8,2) zerofill)")
	require.NoError(t, err)
	cols := built.GetDdl().GetCreateTable().GetTableDef().Cols
	require.Equal(t, int32(types.T_int32), FindColumn(cols, "s").Typ.Id)
	require.Equal(t, int32(types.T_uint32), FindColumn(cols, "u").Typ.Id)
	require.Equal(t, types.NumericAttributeZerofillMask, FindColumn(cols, "d").Typ.NumericAttributes)
}

func TestIntegerZerofillPreservesMediumIntContract(t *testing.T) {
	for _, decl := range []string{
		"mediumint zerofill", "int3 zerofill",
		"mediumint(4) unsigned zerofill", "int3(4) unsigned zerofill",
	} {
		t.Run(decl, func(t *testing.T) {
			opt := newTestOptimizer(t)
			// Both the ordinary DDL path and the archive preflight retain
			// the same 24-bit type; do not reinterpret older signed bytes.
			for _, ctx := range []context.Context{
				opt.ctxt.GetContext(),
				WithTableDumpV1IntegerZerofillReplay(opt.ctxt.GetContext()),
			} {
				opt.ctxt.SetContext(ctx)
				built, err := buildSingleStmt(opt, t, "create table t(v "+decl+")")
				require.NoError(t, err)
				column := FindColumn(built.GetDdl().GetCreateTable().GetTableDef().Cols, "v")
				require.NotNil(t, column)
				require.Equal(t, int32(types.T_uint32), column.Typ.Id)
				require.Equal(t, int32(24), column.Typ.Width)
				require.Zero(t, column.Typ.NumericAttributes)
			}
		})
	}
}
