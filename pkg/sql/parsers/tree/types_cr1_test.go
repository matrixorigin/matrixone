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

package tree

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
)

func TestMySQLRoutineCR1TreeFloatZeroScale(t *testing.T) {
	newType := func(family Family, familyStr string, oid defines.MysqlType, width, displayWith, scale int32, unsigned, zerofill bool) *T {
		locale := ""
		return &T{
			InternalType: InternalType{
				Family:       family,
				FamilyString: familyStr,
				Width:        width,
				DisplayWith:  displayWith,
				Scale:        scale,
				Unsigned:     unsigned,
				Zerofill:     zerofill,
				Locale:       &locale,
				Oid:          uint32(oid),
			},
		}
	}

	float8Zero := newType(FloatFamily, "float", defines.MYSQL_TYPE_FLOAT, 32, 8, 0, false, false)
	arrayFloat8Zero := &T{
		InternalType: InternalType{
			Family:        ArrayFamily,
			FamilyString:  "array",
			ArrayContents: float8Zero,
		},
	}

	cases := []struct {
		name           string
		typ            *T
		wantRoutineRet string
		wantDefault    string
	}{
		{
			name:           "float_8_0",
			typ:            float8Zero,
			wantRoutineRet: "float(8, 0)",
			wantDefault:    "float(8)",
		},
		{
			name:           "float_0_0",
			typ:            newType(FloatFamily, "float", defines.MYSQL_TYPE_FLOAT, 32, DefaultDisplayWidth, 0, false, false),
			wantRoutineRet: "float(0, 0)",
			wantDefault:    "float(0)",
		},
		{
			name:           "float_24_0",
			typ:            newType(FloatFamily, "float", defines.MYSQL_TYPE_DOUBLE, 64, 24, 0, false, false),
			wantRoutineRet: "float(24, 0)",
			wantDefault:    "float(24)",
		},
		{
			name:           "double_10_0",
			typ:            newType(FloatFamily, "double", defines.MYSQL_TYPE_DOUBLE, 64, 10, 0, false, false),
			wantRoutineRet: "double(10, 0)",
			wantDefault:    "double(10)",
		},
		{
			name:           "real_10_0",
			typ:            newType(FloatFamily, "real", defines.MYSQL_TYPE_DOUBLE, 64, 10, 0, false, false),
			wantRoutineRet: "real(10, 0)",
			wantDefault:    "real(10)",
		},
		{
			name:           "float_8_0_unsigned",
			typ:            newType(FloatFamily, "float", defines.MYSQL_TYPE_FLOAT, 32, 8, 0, true, false),
			wantRoutineRet: "float(8, 0) unsigned",
			wantDefault:    "float(8) unsigned",
		},
		{
			name:           "float_8_0_zerofill",
			typ:            newType(FloatFamily, "float", defines.MYSQL_TYPE_FLOAT, 32, 8, 0, false, true),
			wantRoutineRet: "float(8, 0) zerofill",
			wantDefault:    "float(8) zerofill",
		},
		{
			name:           "array_float_8_0",
			typ:            arrayFloat8Zero,
			wantRoutineRet: "array(float(8, 0))",
			wantDefault:    "array(float(8))",
		},
		{
			name:           "float_bare",
			typ:            newType(FloatFamily, "float", defines.MYSQL_TYPE_FLOAT, 32, NotDefineDisplayWidth, NotDefineDec, false, false),
			wantRoutineRet: "float",
			wantDefault:    "float",
		},
		{
			name:           "float_8_omitted_scale",
			typ:            newType(FloatFamily, "float", defines.MYSQL_TYPE_FLOAT, 32, 8, NotDefineDec, false, false),
			wantRoutineRet: "float(8)",
			wantDefault:    "float(8)",
		},
		{
			name:           "float_24_omitted_scale",
			typ:            newType(FloatFamily, "float", defines.MYSQL_TYPE_DOUBLE, 64, 24, NotDefineDec, false, false),
			wantRoutineRet: "float(24)",
			wantDefault:    "float(24)",
		},
		{
			name:           "float_8_1_positive_scale",
			typ:            newType(FloatFamily, "float", defines.MYSQL_TYPE_FLOAT, 32, 8, 1, false, false),
			wantRoutineRet: "float(8, 1)",
			wantDefault:    "float(8, 1)",
		},
		{
			name:           "float_uninitialized_width_zero",
			typ:            newType(FloatFamily, "float", defines.MYSQL_TYPE_FLOAT, 32, NotDefineDisplayWidth, 0, false, false),
			wantRoutineRet: "float",
			wantDefault:    "float",
		},
		{
			name:           "decimal_10_0",
			typ:            newType(FloatFamily, "decimal", defines.MYSQL_TYPE_DECIMAL, 64, 10, 0, false, false),
			wantRoutineRet: "decimal(10)",
			wantDefault:    "decimal(10)",
		},
		{
			name:           "int_8",
			typ:            newType(IntFamily, "int", defines.MYSQL_TYPE_LONG, 32, 8, 0, false, false),
			wantRoutineRet: "int(8)",
			wantDefault:    "int(8)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantDefault, String(NewReturnType(tc.typ), dialect.MYSQL))

			fn := NewCreateFunction(
				false,
				NewFuncName("f", ObjectNamePrefix{}),
				nil,
				NewReturnType(tc.typ),
				string(SQL),
				false,
				"",
				"",
			)
			fn.Routine = &ReturnStmt{Expr: NewNumVal(int64(1), "1", false, P_int64)}
			defer fn.Free()

			got := String(fn, dialect.MYSQL)
			require.Contains(t, got, "returns "+tc.wantRoutineRet+" return 1")
		})
	}
}
