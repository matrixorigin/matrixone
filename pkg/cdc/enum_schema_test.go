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

package cdc

import (
	"errors"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestValidateSinkEnumSchema(t *testing.T) {
	def := &plan.TableDef{Cols: []*plan.ColDef{{
		Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "3#1:20:1:A", EnumEncoding: types.EnumEncodingFramed, EnumCollation: types.EnumCollationUTF8Bin},
	}}}
	for _, tc := range []struct {
		name, columnType string
		collation        any
		want             string
	}{
		{"match", "enum('2','','A')", "utf8mb4_bin", ""},
		{"reordered", "enum('A','','2')", "utf8mb4_bin", "different ordered members"},
		{"collation", "enum('2','','A')", "utf8mb4_general_ci", "different collation"},
		{"missing collation", "enum('2','','A')", nil, "different collation"},
		{"different type", "varchar(20)", "utf8mb4_bin", "not ENUM"},
		{"invalid type", "enum('bad'", "utf8mb4_bin", "invalid type"},
		{"missing", "", nil, "missing an ENUM column"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			defer db.Close()
			rows := sqlmock.NewRows([]string{"COLUMN_NAME", "COLUMN_TYPE", "COLLATION_NAME"})
			if tc.columnType != "" {
				rows.AddRow("E", tc.columnType, tc.collation)
			}
			mock.ExpectQuery(regexp.QuoteMeta("SELECT COLUMN_NAME, COLUMN_TYPE, COLLATION_NAME FROM information_schema.columns WHERE table_schema = ? AND table_name = ?")).
				WithArgs("dst", "t").WillReturnRows(rows)
			err = validateSinkEnumSchema(t.Context(), db, "dst", "t", def, false)
			if tc.want == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.want)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
	t.Run("no enum does not query", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		require.NoError(t, validateSinkEnumSchema(t.Context(), db, "dst", "t", &plan.TableDef{}, false))
		require.NoError(t, mock.ExpectationsWereMet())
	})
	t.Run("query error is returned", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectQuery("SELECT COLUMN_NAME").WithArgs("dst", "t").WillReturnError(errors.New("connection lost"))
		require.ErrorContains(t, validateSinkEnumSchema(t.Context(), db, "dst", "t", def, false), "connection lost")
		require.NoError(t, mock.ExpectationsWereMet())
	})
	t.Run("legacy domain remains transferable", func(t *testing.T) {
		legacy := &plan.TableDef{Cols: []*plan.ColDef{{
			Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "2,,A"},
		}}}
		for _, collation := range []any{nil, "utf8mb4_bin"} {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			mock.ExpectQuery("SELECT COLUMN_NAME").WithArgs("dst", "t").WillReturnRows(
				sqlmock.NewRows([]string{"COLUMN_NAME", "COLUMN_TYPE", "COLLATION_NAME"}).AddRow("e", "enum('2','','A')", collation))
			require.NoError(t, validateSinkEnumSchema(t.Context(), db, "dst", "t", legacy, false))
			mock.ExpectClose()
			require.NoError(t, db.Close())
			require.NoError(t, mock.ExpectationsWereMet())
		}
	})
	t.Run("legacy empty member in MO catalog", func(t *testing.T) {
		legacy := &plan.TableDef{Cols: []*plan.ColDef{{Name: "e", Typ: plan.Type{Id: int32(types.T_enum)}}}}
		for _, isMO := range []bool{true, false} {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			mock.ExpectQuery("SELECT COLUMN_NAME").WithArgs("dst", "t").WillReturnRows(
				sqlmock.NewRows([]string{"COLUMN_NAME", "COLUMN_TYPE", "COLLATION_NAME"}).AddRow("e", "enum", "utf8_bin"))
			err = validateSinkEnumSchema(t.Context(), db, "dst", "t", legacy, isMO)
			if isMO {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			mock.ExpectClose()
			require.NoError(t, db.Close())
			require.NoError(t, mock.ExpectationsWereMet())
		}
	})
}
