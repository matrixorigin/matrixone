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

// Compare the key's ordered identities with an already supported declaration
// order, including a newly allocated column that reuses an old key spelling.
func TestAlterCopyPrimaryKeyForwardReferenceIdentity(t *testing.T) {
	for _, typ := range []string{"int", "bigint", "smallint", "decimal(10,2)", "varchar(12)", "varbinary(8)", "date"} {
		for _, newPart := range []bool{false, true} {
			for _, change := range []bool{false, true} {
				for _, producerFirst := range []bool{false, true} {
					for _, reuse := range []bool{false, true} {
						for _, reverse := range []bool{false, true} {
							for _, twice := range []bool{false, true} {
								for _, index := range []string{"", ",key ix(v)", ",unique key ix(v)"} {
									name := fmt.Sprintf("%s/new=%t/change=%t/producer-first=%t/reuse=%t/reverse=%t/twice=%t/index=%s", typ, newPart, change, producerFirst, reuse, reverse, twice, index)
									t.Run(name, func(t *testing.T) {
										ddl := "id int,v int"
										literal := "7"
										switch typ {
										case "varchar(12)", "varbinary(8)":
											literal = "'seven'"
										case "date":
											literal = "'2026-01-01'"
										case "decimal(10,2)":
											literal = "7.25"
										}
										var addA string
										if newPart {
											addA = "add column a " + typ + " not null default " + literal
										} else {
											ddl += ",a " + typ
										}
										ddl += index
										rename := "rename column a to b"
										if change {
											rename = "change column a b " + typ + " default " + literal
										}
										final := "b"
										mutations := []string{rename}
										if twice {
											final = "c"
											mutations = append(mutations, "rename column b to c")
										}
										if reuse {
											mutations = append(mutations, "add column a "+typ+" default "+literal)
										}
										addK := "add column k " + typ + " not null default " + literal
										parts := []string{"a", "k"}
										keys := []string{final, "k"}
										if reverse {
											parts = []string{"k", "a"}
											keys = []string{"k", final}
										}
										pk := "add primary key(" + strings.Join(parts, ",") + ")"
										forward := []string{pk}
										control := []string{}
										if newPart {
											forward = append(forward, addA)
											control = append(control, addA)
										}
										if producerFirst {
											forward = append(forward, addK)
										}
										forward = append(forward, mutations...)
										if !producerFirst {
											forward = append(forward, addK)
										}
										control = append(control, addK, pk)
										control = append(control, mutations...)
										// The same effective key and type must be planned on either
										// clause order. The old source is never modified.
										var defs []*plan.TableDef
										for _, clauses := range [][]string{forward, control} {
											mock := NewMockOptimizer(false)
											registerCreateTableWithIndexesForTest(t, mock, "create table t_identity("+ddl+")", 8230)
											p, err := buildSingleStmt(mock, t, "alter table t_identity algorithm=copy, "+strings.Join(clauses, ", "))
											require.NoError(t, err)
											def := p.GetDdl().GetAlterTable().CopyTableDef
											require.Equal(t, keys, def.Pkey.Names)
											for _, key := range keys {
												col := FindColumn(def.Cols, key)
												require.NotNil(t, col)
												require.NotNil(t, col.Default)
												require.False(t, col.Default.NullAbility)
											}
											if reuse {
												col := FindColumn(def.Cols, "a")
												require.NotNil(t, col)
												require.True(t, col.Default.NullAbility)
											}
											require.True(t, catalog.IsFakePkName(mock.ctxt.tables["t_identity"].Pkey.PkeyColName))
											defs = append(defs, def)
										}
										for _, key := range keys {
											require.Equal(t, FindColumn(defs[0].Cols, key).Typ, FindColumn(defs[1].Cols, key).Typ)
										}
									})
								}
							}
						}
					}
				}
			}
		}
	}
}

func TestAlterCopyPrimaryKeyForwardReferenceFinalType(t *testing.T) {
	for _, tc := range []struct {
		ddl, forward, control string
		code                  uint16
		keys                  []string
	}{
		{"v int", "add primary key(k),add column k text not null,modify column k varchar(32) not null default 'key'", "add column k text not null,modify column k varchar(32) not null default 'key',add primary key(k)", 0, []string{"k"}},
		{"v int", "add primary key(k),add column k varchar(32) not null default 'key',modify column k text", "add column k varchar(32) not null default 'key',modify column k text,add primary key(k)", moerr.ErrNotSupported, nil},
		{"a text,v int", "add primary key(a,k),modify column a varchar(32),add column k int not null default 7", "modify column a varchar(32),add column k int not null default 7,add primary key(a,k)", 0, []string{"a", "k"}},
		{"a varchar(32),v int", "add primary key(a,k),add column k int not null default 7,modify column a text", "modify column a text,add column k int not null default 7,add primary key(a,k)", moerr.ErrNotSupported, nil},
		{"v int", "add primary key(k),add column k text not null,change column k z varchar(32) not null default 'key'", "add column k text not null,change column k z varchar(32) not null default 'key',add primary key(z)", 0, []string{"z"}},
		{"a int,v int", "add primary key(a,k),drop column a,add column a int default 9,add column k int not null default 7", "add column k int not null default 7,add primary key(a,k),drop column a,add column a int default 9", 0, []string{"k"}},
		{"a int primary key,v int", "add primary key((a+1))", "add primary key((a+1))", moerr.ErrMultiplePriKey, nil},
		{"a int,v int", "add primary key((a+1))", "add primary key((a+1))", moerr.ErrNotSupported, nil},
		{"v int", "add primary key(k,k),add column k int", "add column k int,add primary key(k,k)", moerr.ErrInvalidInput, nil},
		{"v int", "add primary key(k),add column k int primary key", "add column k int primary key,add primary key(k)", moerr.ErrMultiplePriKey, nil},
		{"a int,v int", "add primary key(a,k),rename column a to k", "rename column a to k,add primary key(k,k)", moerr.ErrInvalidInput, nil},
	} {
		t.Run(tc.forward, func(t *testing.T) {
			var defs []*plan.TableDef
			for _, clauses := range []string{tc.forward, tc.control} {
				mock := NewMockOptimizer(false)
				registerCreateTableWithIndexesForTest(t, mock, "create table t_final("+tc.ddl+")", 8231)
				p, err := buildSingleStmt(mock, t, "alter table t_final algorithm=copy, "+clauses)
				if tc.code != 0 {
					require.Error(t, err)
					require.True(t, moerr.IsMoErrCode(err, tc.code), err)
					continue
				}
				require.NoError(t, err)
				def := p.GetDdl().GetAlterTable().CopyTableDef
				require.Equal(t, tc.keys, def.Pkey.Names)
				defs = append(defs, def)
			}
			if tc.code == 0 {
				for _, key := range tc.keys {
					require.Equal(t, FindColumn(defs[0].Cols, key).Typ, FindColumn(defs[1].Cols, key).Typ)
					require.False(t, FindColumn(defs[0].Cols, key).Default.NullAbility)
				}
			}
		})
	}
}
