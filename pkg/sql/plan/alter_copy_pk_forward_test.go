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
	"github.com/matrixorigin/matrixone/pkg/container/types"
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
									mock := newTestOptimizer(t)
									registerPKForwardTable(t, mock, "create table t_forward(id int, a "+typ+", v int)", 8210)
									source := mock.ctxt.tables["t_forward"]
									if existingIndex != "" {
										addAlterTestIndex(t, mock, source, "ix", "v", strings.Contains(existingIndex, "unique"))
									}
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
			mock := newTestOptimizer(t)
			registerPKForwardTable(t, mock, "create table t_invalid("+tc.ddl+")", 8211)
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
		{"id int, a int", "add column k int, add primary key(k), rename column k to z", []string{"z"}},
		{"id int, a int", "add primary key(k1,k2), add column k1 int, add column k2 bigint", []string{"k1", "k2"}},
		{"id int primary key, a int", "drop primary key, add primary key(k), add column k bigint", []string{"k"}},
		{"id int, a int", "add primary key(k), add column k int, drop primary key, add primary key(a)", []string{"a"}},
	} {
		t.Run(tc.clauses, func(t *testing.T) {
			mock := newTestOptimizer(t)
			registerPKForwardTable(t, mock, "create table t_order("+tc.ddl+")", 8220)
			p, err := buildSingleStmt(mock, t, "alter table t_order algorithm=copy, "+tc.clauses)
			require.NoError(t, err)
			def := p.GetDdl().GetAlterTable().CopyTableDef
			require.Equal(t, tc.keys, def.Pkey.Names)
			for _, key := range tc.keys {
				col := FindColumn(def.Cols, key)
				require.NotNil(t, col)
				require.NotNil(t, col.Default)
				// The normal rename path copies Default metadata, which drives
				// the effective NOT NULL constraint in the generated CREATE DDL.
				require.False(t, col.Default.NullAbility)
			}
		})
	}
}

func registerPKForwardTable(t *testing.T, mock *MockOptimizer, ddl string, id uint64) {
	t.Helper()
	source, err := buildTestCreateTableStmt(mock, ddl)
	require.NoError(t, err)
	source.TblId = id
	source.Cols = append(source.Cols, &plan.ColDef{Name: catalog.Row_ID, OriginName: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}, Default: &plan.Default{}})
	for i, col := range source.Cols {
		col.ColId = uint64(i + 1)
		col.Seqnum = uint32(i + 1)
	}
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: "tpch", ObjName: source.Name, Obj: int64(id)}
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
											mock := newTestOptimizer(t)
											registerPKForwardTable(t, mock, "create table t_identity("+strings.TrimSuffix(ddl, index)+")", 8230)
											if index != "" {
												addAlterTestIndex(t, mock, mock.ctxt.tables["t_identity"], "ix", "v", strings.Contains(index, "unique"))
											}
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
				mock := newTestOptimizer(t)
				registerPKForwardTable(t, mock, "create table t_final("+tc.ddl+")", 8231)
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

// A resolved deferred identity has the same explicit NULL/default validation
// as a key bound by the established producer-first order. Compare diagnostics
// and the durable default metadata, not just final key names.
func TestAlterCopyPrimaryKeyForwardReferenceDefaultOrder(t *testing.T) {
	for _, typ := range []string{"int", "bigint", "smallint", "decimal(10,2)", "varchar(12)", "varbinary(8)", "date"} {
		literal, next := "7", "8"
		switch typ {
		case "decimal(10,2)":
			literal, next = "7.25", "8.50"
		case "varchar(12)", "varbinary(8)":
			literal, next = "'seven'", "'eight'"
		case "date":
			literal, next = "'2026-01-01'", "'2026-02-01'"
		}
		for _, existing := range []bool{false, true} {
			for _, rename := range []bool{false, true} {
				for _, op := range []string{"set-null", "set-paren-null", "set-cast-null", "set-value", "modify-null-default", "modify-nullable", "modify-value", "change-null-default", "change-nullable", "change-value", "modify-nullable-value", "change-nullable-value", "cast-rename", "set-value-rename", "cast-overwritten", "unrelated", "drop-default"} {
					t.Run(fmt.Sprintf("%s/existing=%t/rename=%t/%s", typ, existing, rename, op), func(t *testing.T) {
						ddl := "v int"
						part := "k"
						addK := "add column k " + typ + " default " + literal
						pk := "add primary key(k)"
						if existing {
							part = "a"
							ddl += ",a " + typ + " default " + literal
							pk = "add primary key(a,k)"
						}
						forward := []string{pk}
						if !existing {
							forward = append(forward, addK)
						}
						control := []string{addK, pk}
						if rename {
							clause := "rename column " + part + " to z"
							forward = append(forward, clause)
							control = append(control, clause)
							part = "z"
						}
						var mutation string
						switch op {
						case "set-null":
							mutation = "alter column " + part + " set default null"
						case "set-paren-null":
							mutation = "alter column " + part + " set default (null)"
						case "set-cast-null":
							mutation = "alter column " + part + " set default (cast(null as signed))"
						case "set-value":
							mutation = "alter column " + part + " set default " + next
						case "modify-null-default":
							mutation = "modify column " + part + " " + typ + " default null"
						case "modify-nullable":
							mutation = "modify column " + part + " " + typ + " null"
						case "modify-value":
							mutation = "modify column " + part + " " + typ + " default " + next
						case "change-null-default":
							mutation = "change column " + part + " q " + typ + " default null"
							part = "q"
						case "change-nullable":
							mutation = "change column " + part + " q " + typ + " null"
							part = "q"
						case "change-value":
							mutation = "change column " + part + " q " + typ + " default " + next
							part = "q"
						case "modify-nullable-value":
							mutation = "modify column " + part + " " + typ + " null default " + next
						case "change-nullable-value":
							mutation = "change column " + part + " q " + typ + " null default " + next
							part = "q"
						case "cast-rename":
							mutation = "alter column " + part + " set default (cast(null as signed)), rename column " + part + " to q"
							part = "q"
						case "set-value-rename":
							mutation = "alter column " + part + " set default " + next + ", rename column " + part + " to q"
							part = "q"
						case "cast-overwritten":
							mutation = "alter column " + part + " set default (cast(null as signed)), modify column " + part + " " + typ + " default " + next
						case "unrelated":
							mutation = "alter column v set default null"
						case "drop-default":
							mutation = "alter column " + part + " drop default"
						}
						forward = append(forward, mutation)
						if existing {
							forward = append(forward, addK)
						}
						control = append(control, mutation)
						var defs [2]*plan.TableDef
						var errs [2]error
						for order, clauses := range [][]string{forward, control} {
							mock := newTestOptimizer(t)
							registerPKForwardTable(t, mock, "create table t_default_order("+ddl+")", 8240)
							p, err := buildSingleStmt(mock, t, "alter table t_default_order algorithm=copy, "+strings.Join(clauses, ", "))
							errs[order] = err
							if err == nil {
								defs[order] = p.GetDdl().GetAlterTable().CopyTableDef
							}
						}
						if op == "modify-null-default" || op == "modify-nullable" || op == "change-null-default" || op == "change-nullable" || op == "modify-nullable-value" || op == "change-nullable-value" {
							require.True(t, moerr.IsMoErrCode(errs[1], moerr.ErrPrimaryCantHaveNull), errs[1])
						}

						if errs[1] != nil {
							require.Error(t, errs[0])
							code, ok := moerr.GetMoErrCode(errs[1])
							require.True(t, ok, errs[1])
							require.True(t, moerr.IsMoErrCode(errs[0], code), "forward %v; control %v", errs[0], errs[1])
							return
						}
						require.NoError(t, errs[0])
						keys := []string{part}
						if existing {
							keys = append(keys, "k")
						}
						require.Equal(t, keys, defs[0].Pkey.Names)
						require.Equal(t, defs[1].Pkey.Names, defs[0].Pkey.Names)
						for _, c := range defs[1].Cols {
							if c.Hidden {
								continue
							}
							other := FindColumn(defs[0].Cols, c.Name)
							require.NotNil(t, other)
							require.Equal(t, c.Typ, other.Typ)
							require.Equal(t, c.Default, other.Default, "default metadata for %s", c.Name)
						}
					})
				}
			}
		}
	}
}

// Dropping the last old key component leaves the COPY's intermediate
// definition without a materialized key. An outstanding forward key must
// not make ordinary CHANGE/RENAME dereference that optional metadata.
func TestAlterCopyPrimaryKeyForwardReferenceAfterColumnDrop(t *testing.T) {
	for _, typ := range []string{"int", "bigint", "smallint", "decimal(10,2)", "varchar(12)", "varbinary(8)", "date"} {
		literal := "7"
		switch typ {
		case "decimal(10,2)":
			literal = "7.25"
		case "varchar(12)", "varbinary(8)":
			literal = "'seven'"
		case "date":
			literal = "'2026-01-01'"
		}
		for _, oldComposite := range []bool{false, true} {
			for _, change := range []bool{false, true} {
				for _, producerFirst := range []bool{false, true} {
					for _, newComposite := range []bool{false, true} {
						for _, reuse := range []bool{false, true} {
							for _, index := range []string{"", "key", "unique"} {
								t.Run(fmt.Sprintf("%s/old-composite=%t/change=%t/producer-first=%t/new-composite=%t/reuse=%t/index=%s", typ, oldComposite, change, producerFirst, newComposite, reuse, index), func(t *testing.T) {
									ddl := "id int primary key,a " + typ + ",v int"
									drops := []string{"drop column id"}
									if oldComposite {
										ddl = "id int,id2 int,a " + typ + ",v int,primary key(id,id2)"
										drops = append(drops, "drop column id2")
									}
									keys := []string{"k"}
									pk := "add primary key(k)"
									if newComposite {
										keys = []string{"b", "k"}
										pk = "add primary key(a,k)"
									}
									addK := "add column k " + typ + " not null default " + literal
									rename := "rename column a to b"
									if change {
										rename = "change column a b " + typ
									}
									forward := append(append([]string{}, drops...), pk)
									if producerFirst {
										forward = append(forward, addK)
									}
									forward = append(forward, rename)
									if reuse {
										forward = append(forward, "add column id int default 9")
									}
									if !producerFirst {
										forward = append(forward, addK)
									}
									control := append(append([]string{}, drops...), addK, pk, rename)
									if reuse {
										control = append(control, "add column id int default 9")
									}
									var defs []*plan.TableDef
									for _, clauses := range [][]string{forward, control} {
										mock := newTestOptimizer(t)
										registerPKForwardTable(t, mock, "create table t_optional("+ddl+")", 8250)
										source := mock.ctxt.tables["t_optional"]
										if index != "" {
											addAlterTestIndex(t, mock, source, "ix", "v", index == "unique")
										}
										p, err := buildSingleStmt(mock, t, "alter table t_optional algorithm=copy, "+strings.Join(clauses, ", "))
										require.NoError(t, err)
										def := p.GetDdl().GetAlterTable().CopyTableDef
										require.Equal(t, keys, def.Pkey.Names)
										for _, key := range keys {
											col := FindColumn(def.Cols, key)
											require.NotNil(t, col)
											require.False(t, col.Default.NullAbility)
										}
										if reuse {
											require.True(t, FindColumn(def.Cols, "id").Default.NullAbility)
										} else {
											require.Nil(t, FindColumn(def.Cols, "id"))
										}
										require.NotNil(t, FindColumn(source.Cols, "id"))
										require.Contains(t, source.Pkey.Names, "id")
										require.Nil(t, FindColumn(source.Cols, "k"))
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

func TestAlterCopyOptionalMaterializedPrimaryKey(t *testing.T) {
	for _, tc := range []struct {
		clauses string
		code    uint16
		keys    []string
	}{
		{"drop column id,rename column a to b", 0, nil},
		{"drop column id,change column a b bigint", 0, nil},
		{"drop column id,add column x int,modify column a bigint,alter column v set default 8", 0, nil},
		{"drop column id,drop primary key", moerr.ErrCantDropFieldOrKey, nil},
		{"drop column id,add primary key(k),drop primary key,add column k int not null default 7", moerr.ErrKeyColumnDoesNotExist, nil},
		{"drop column id,add primary key(k),rename column a to b,add column k int not null default 7,drop primary key,add primary key(b)", 0, []string{"b"}},
		{"drop column id,add primary key(k),add column k int not null default 7,drop primary key", 0, nil},
		{"drop column id,add column k int primary key", 0, []string{"k"}},
	} {
		t.Run(tc.clauses, func(t *testing.T) {
			mock := newTestOptimizer(t)
			registerPKForwardTable(t, mock, "create table t_keyless(id int primary key,a int,v int)", 8251)
			p, err := buildSingleStmt(mock, t, "alter table t_keyless algorithm=copy, "+tc.clauses)
			if tc.code != 0 {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, tc.code), err)
				return
			}
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			def := alter.CopyTableDef
			if tc.keys == nil {
				// A keyless intermediate or final COPY reconstructs an ordinary
				// table, rather than synthesizing a user-visible PRIMARY KEY.
				require.NotContains(t, alter.CreateTmpTableSql, "PRIMARY KEY (")
				require.True(t, def.Pkey == nil || catalog.IsFakePkName(def.Pkey.PkeyColName))
			} else {
				require.Equal(t, tc.keys, def.Pkey.Names)
			}
		})
	}
}
