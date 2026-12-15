// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

const scaleAbovePrecisionMessage = "For float(M,D), double(M,D) or decimal(M,D), M must be >= D"

func TestFloatDecimalScaleDiagnostic(t *testing.T) {
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"decimal_create", "create table t (id int, price decimal(5,6));"},
		{"numeric_create", "create table t (id int, amount numeric(6,7));"},
		{"float_create", "create table t (id int, ratio float(10,11));"},
		{"double_create", "create table t (id int, ratio double(3,4));"},
		{"double_precision_create", "create table t (id int, ratio double precision(3,4));"},
		{"decimal_cast", "select cast(1 as decimal(10,11));"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), tc.sql, 1)
			t.Logf("ParseOne error: %v", err)
			require.Error(t, err)
			require.Nil(t, stmt)
			var positioned PositionedErr
			require.ErrorAs(t, err, &positioned)
			require.Equal(t, 0, positioned.Line)
			require.Equal(t, strings.LastIndex(tc.sql, "));")+1, positioned.Col)
			require.Equal(t, "));", positioned.Near)
			require.Contains(t, positioned.Err, scaleAbovePrecisionMessage)
			require.NotContains(t, positioned.Err, "(column 'a')")
			require.NotContains(t, positioned.Err, "M must be >= D)")
			require.Equal(t, "You have an error in your SQL syntax; check the manual that corresponds to your MatrixOne server version for the right syntax to use. "+scaleAbovePrecisionMessage, positioned.Err)
		})
	}
}

func TestFloatDecimalScaleAcceptedBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name         string
		typ          string
		familyString string
		width        int32
		oid          defines.MysqlType
		displayWidth int32
		scale        int32
	}{
		{"float_equal", "float(30,30)", "float", 32, defines.MYSQL_TYPE_FLOAT, 30, 30},
		{"float_limits", "float(255,30)", "float", 32, defines.MYSQL_TYPE_FLOAT, 255, 30},
		{"double_limits", "double(255,30)", "double", 64, defines.MYSQL_TYPE_DOUBLE, 255, 30},
		{"double_precision_limits", "double precision(255,30)", "double", 64, defines.MYSQL_TYPE_DOUBLE, 255, 30},
		{"decimal_equal", "decimal(16,16)", "decimal", 64, defines.MYSQL_TYPE_DECIMAL, 16, 16},
		{"numeric_equal", "numeric(38,38)", "numeric", 128, defines.MYSQL_TYPE_DECIMAL, 38, 38},
		{"decimal_limits", "decimal(65,30)", "decimal", 256, defines.MYSQL_TYPE_DECIMAL, 65, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseOne(t.Context(), "create table t (id int, actual_column "+tc.typ+")", 1)
			require.NoError(t, err)
			require.NotNil(t, stmt)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			require.Len(t, create.Defs, 2)
			column := create.Defs[1].(*tree.ColumnTableDef)
			require.Equal(t, "actual_column", column.Name.ColName())
			internal := column.Type.(*tree.T).InternalType
			require.Equal(t, tc.familyString, internal.FamilyString)
			require.Equal(t, tc.width, internal.Width)
			require.Equal(t, uint32(tc.oid), internal.Oid)
			require.Equal(t, tc.displayWidth, internal.DisplayWith)
			require.Equal(t, tc.scale, internal.Scale)
		})
	}
}
