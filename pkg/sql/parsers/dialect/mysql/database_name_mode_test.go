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

package mysql

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func TestDatabaseStatementsUseSameCatalogName(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode int64
		want string
	}{
		{"case sensitive", 0, "QaMode2Base"},
		{"stored lowercase", 1, "qamode2base"},
		{"case preserving", 2, "QaMode2Base"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			create, err := ParseOne(t.Context(), "CREATE DATABASE QaMode2Base", tc.mode)
			require.NoError(t, err)
			defer create.Free()
			require.Equal(t, tc.want, string(create.(*tree.CreateDatabase).Name))

			for _, sql := range []string{"USE QaMode2Base", "USE `QaMode2Base`"} {
				t.Run(sql, func(t *testing.T) {
					use, err := ParseOne(t.Context(), sql, tc.mode)
					require.NoError(t, err)
					defer use.Free()
					require.Equal(t, tc.want, use.(*tree.Use).Name.Compare())
				})
			}

			for _, stmt := range []struct {
				sql      string
				ifExists bool
			}{
				{"DROP DATABASE QaMode2Base", false},
				{"DROP DATABASE IF EXISTS `QaMode2Base`", true},
				{"DROP SCHEMA `QaMode2Base`", false},
				{"DROP SCHEMA IF EXISTS QaMode2Base", true},
			} {
				t.Run(stmt.sql, func(t *testing.T) {
					drop, err := ParseOne(t.Context(), stmt.sql, tc.mode)
					require.NoError(t, err)
					defer drop.Free()
					db := drop.(*tree.DropDatabase)
					require.Equal(t, tc.want, string(db.Name))
					require.Equal(t, stmt.ifExists, db.IfExists)
				})
			}
		})
	}
}
