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

package plan

import (
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestAlterCopyPrimaryKeyForwardReference(t *testing.T) {
	for _, typ := range []string{"int", "bigint", "smallint", "decimal(10,2)", "varchar(12)", "varbinary(8)", "date"} {
		for _, producer := range []struct{ name, clause string }{
			{"add", "add column k " + typ + " not null"},
			{"rename", "rename column a to k"},
			{"change", "change column a k " + typ},
		} {
			for _, keys := range [][]string{{"k"}, {"id", "k"}} {
				for _, keyFirst := range []bool{false, true} {
					for _, existingIndex := range []string{"", ", key ix(v)", ", unique key ix(v)"} {
						for _, position := range []string{"first", "after v"} {
							for _, algorithm := range []string{"", "algorithm=copy, "} {
								name := fmt.Sprintf("%s/%s/%s/key-first=%t/index=%s/extra=%s/algorithm=%s", typ, producer.name, strings.Join(keys, ","), keyFirst, existingIndex, position, algorithm)
								t.Run(name, func(t *testing.T) {
									mock := NewMockOptimizer(false)
									registerCreateTableWithIndexesForTest(t, mock, "create table t_forward(id int, a "+typ+", v int"+existingIndex+")", 8210)
									source := mock.ctxt.tables["t_forward"]
									pk := "add primary key(" + strings.Join(keys, ",") + ")"
									clauses := producer.clause + ", " + pk
									if keyFirst {
										clauses = pk + ", " + producer.clause
									}
									clauses += ", add column extra int " + position
									p, err := buildSingleStmt(mock, t, "alter table t_forward "+algorithm+clauses)
									require.NoError(t, err)
									alter := p.GetDdl().GetAlterTable()
									require.Equal(t, plan.AlterTable_COPY, alter.AlgorithmType)
									def := alter.CopyTableDef
									require.Equal(t, keys, def.Pkey.Names)
									if len(keys) == 1 {
										require.Equal(t, "k", def.Pkey.PkeyColName)
										require.True(t, FindColumn(def.Cols, "k").Primary)
									} else {
										require.Equal(t, catalog.CPrimaryKeyColName, def.Pkey.PkeyColName)
										require.NotNil(t, def.Pkey.CompPkeyCol)
									}
									for _, key := range keys {
										require.True(t, FindColumn(def.Cols, key).NotNull)
									}
									require.NotNil(t, FindColumn(def.Cols, "extra"))
									if producer.name == "add" {
										require.NotNil(t, FindColumn(def.Cols, "a"))
									} else {
										require.Nil(t, FindColumn(def.Cols, "a"))
									}
									require.Contains(t, alter.CreateTmpTableSql, "PRIMARY KEY (")
									require.False(t, alter.Options.SkipPkDedup)
									if existingIndex != "" {
										require.False(t, alter.Options.SkipIndexesCopy["ix"])
									}
									// Planning must not mutate the original definition.
									require.True(t, catalog.IsFakePkName(source.Pkey.PkeyColName))
									require.NotNil(t, FindColumn(source.Cols, "a"))
									require.Nil(t, FindColumn(source.Cols, "k"))
								})
							}
						}
					}
				}
			}
		}
	}
}

func TestAlterCopyPrimaryKeyForwardReferenceErrors(t *testing.T) {
	for _, tc := range []struct {
		ddl, clause string
		code        uint16
	}{
		{"id int, a int", "add primary key(missing), add column k int", moerr.ErrKeyColumnDoesNotExist},
		{"id int, a int", "add primary key(k), add primary key(a), add column k int", moerr.ErrMultiplePriKey},
		{"id int primary key, a int", "add primary key(k), add column k int", moerr.ErrMultiplePriKey},
		{"id int, a int", "add primary key(k), add column k json", moerr.ErrNotSupported},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			registerCreateTableWithIndexesForTest(t, mock, "create table t_invalid("+tc.ddl+")", 8211)
			_, err := buildSingleStmt(mock, t, "alter table t_invalid algorithm=copy, "+tc.clause)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, tc.code), err)
			require.Nil(t, FindColumn(mock.ctxt.tables["t_invalid"].Cols, "k"))
		})
	}
}

func TestAlterCopyPrimaryKeyForwardReferenceOrderAfterBinding(t *testing.T) {
	for _, tc := range []struct {
		ddl, clauses string
		keys         []string
	}{
		{"id int, a int", "add primary key(k), add column k int, rename column k to z", []string{"z"}},
		{"id int, a int", "add primary key(k1,k2), add column k1 int, add column k2 bigint", []string{"k1", "k2"}},
		{"id int primary key, a int", "drop primary key, add primary key(k), add column k bigint", []string{"k"}},
		{"id int, a int", "add primary key(k), add column k int, drop primary key, add primary key(a)", []string{"a"}},
	} {
		t.Run(tc.clauses, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			registerCreateTableWithIndexesForTest(t, mock, "create table t_order("+tc.ddl+")", 8220)
			p, err := buildSingleStmt(mock, t, "alter table t_order algorithm=copy, "+tc.clauses)
			require.NoError(t, err)
			def := p.GetDdl().GetAlterTable().CopyTableDef
			require.Equal(t, tc.keys, def.Pkey.Names)
			for _, key := range tc.keys {
				require.True(t, FindColumn(def.Cols, key).NotNull)
			}
		})
	}
}
