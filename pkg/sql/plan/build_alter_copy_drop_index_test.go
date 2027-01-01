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
	"fmt"
	"strings"
	"testing"

	"github.com/gogo/protobuf/proto"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// Exercise the real COPY planner, not only the dependency helper. A paired
// drop is independent of clause order and retains unrelated index/data mapping.
func TestAlterCopyPairedIndexColumnDrop(t *testing.T) {
	for _, typ := range []string{"int", "bigint", "decimal(12,3)", "varchar(40)", "char(20)", "date", "varbinary(20)"} {
		for _, index := range []string{"key ix(v)", "unique key ix(v)", "key ix(v,z)", "unique key ix(v,z)", "key ix((lower(v)))", "key ix((lower(v)),z)"} {
			if strings.Contains(index, "lower(") && !strings.HasPrefix(typ, "varchar") && !strings.HasPrefix(typ, "char") {
				continue
			}
			for _, pk := range []string{"", ",primary key(id)", ",primary key(id,z)"} {
				for _, first := range []bool{true, false} {
					for _, keyword := range []string{"index", "key"} {
						for _, algorithm := range []string{"", "algorithm=copy,"} {
							for _, spelling := range []string{"ix", "`IX`"} {
								name := fmt.Sprintf("%s/%s/%s/%t/%s/%s/%s", typ, index, pk, first, keyword, algorithm, spelling)
								t.Run(name, func(t *testing.T) {
									mock := newCheckAlterOptimizer(t, "create table check_t(id int not null,v "+typ+",z int not null"+pk+","+index+",key keep_idx(z))")
									source := mock.ctxt.tables["check_t"]
									before := proto.Clone(source).(*planpb.TableDef)
									drop := "drop " + keyword + " " + spelling
									clause := "drop column v," + drop
									if first {
										clause = drop + ",drop column v"
									}
									p, err := buildSingleStmt(mock, t, "alter table check_t "+algorithm+clause)
									require.NoError(t, err)
									alter := p.GetDdl().GetAlterTable()
									require.Equal(t, planpb.AlterTable_COPY, alter.AlgorithmType)
									def := alter.CopyTableDef
									require.Nil(t, FindColumn(def.Cols, "v"))
									require.NotNil(t, FindColumn(def.Cols, "id"))
									require.NotNil(t, FindColumn(def.Cols, "z"))
									require.Len(t, def.Indexes, 1)
									require.Equal(t, "keep_idx", def.Indexes[0].IndexName)
									for _, col := range def.Cols {
										require.False(t, isFunctionalColumn(col))
									}
									require.False(t, alter.Options.SkipIndexesCopy["ix"])
									require.Equal(t, before, source)
								})
							}
						}
					}
				}
			}
		}
	}
}

func TestAlterCopyPairedIndexDropBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name, definition, clause string
		valid                    bool
		wantIndex                string
	}{
		{"renamed source", "id int primary key,v int,z int,key ix(v),key keep_idx(z)", "rename column v to x,drop index ix,drop column x", true, "keep_idx"},
		{"renamed source reverse", "id int primary key,v int,z int,key ix(v),key keep_idx(z)", "rename column v to x,drop column x,drop index ix", true, "keep_idx"},
		{"replacement index name", "id int primary key,v int,z int,key ix(v)", "drop column v,drop index ix,add index ix(z)", true, "ix"},
		{"replacement index name reverse", "id int primary key,v int,z int,key ix(v)", "drop index ix,drop column v,add index ix(z)", true, "ix"},
		{"cancel inline replacement", "i int primary key,v int,z int,unique key ix(v),unique key peer(z)", "rename key ix to tmp,drop key tmp,add column tmp int unique,rename key tmp to fresh,drop column v,drop constraint fresh", true, "peer"},
		{"renamed peer is not a replacement", "i int primary key,v int,z int,unique key ix(v),unique key peer(z)", "drop key ix,drop column v,rename key peer to ix,drop constraint ix", false, ""},
		{"functional peer remains", "id int primary key,v int,z int,key ix((v+1)),key peer((v+2))", "drop index ix,drop column v", false, ""},
		{"functional peer remains reverse", "id int primary key,v int,z int,key ix((v+1)),key peer((v+2))", "drop column v,drop index ix", false, ""},
		{"standalone functional dependency", "id int primary key,v int,z int,key ix((v+1))", "drop column v", false, ""},
		{"unknown explicit index", "id int primary key,v int,z int,key ix(v)", "drop column v,drop index absent", false, ""},
		{"duplicate explicit drop", "id int primary key,v int,z int,key ix(v)", "drop column v,drop index ix,drop index ix", false, ""},
		{"unrelated ordinary index remains unsupported", "id int primary key,v int,z int,key ix(z)", "drop column v,drop index ix", false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table check_t("+tc.definition+")")
			source := mock.ctxt.tables["check_t"]
			before := proto.Clone(source).(*planpb.TableDef)
			p, err := buildSingleStmt(mock, t, "alter table check_t algorithm=copy,"+tc.clause)
			if !tc.valid {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				alter := p.GetDdl().GetAlterTable()
				require.Len(t, alter.CopyTableDef.Indexes, 1)
				require.Equal(t, tc.wantIndex, alter.CopyTableDef.Indexes[0].IndexName)
				require.False(t, alter.Options.SkipIndexesCopy["ix"])
			}
			require.Equal(t, before, source)
		})
	}
}

// Renaming the source before removing it must not confuse its original
// index binding, whichever legal DROP order the caller chose.
func TestAlterCopyPairedIndexRenameDropMatrix(t *testing.T) {
	for _, typ := range []string{"int", "bigint", "decimal(12,3)", "varchar(40)", "char(20)", "date", "varbinary(20)"} {
		for _, index := range []string{"key ix(v)", "unique key ix(v)", "key ix(v,z)", "unique key ix(v,z)"} {
			for _, pk := range []string{"", ",primary key(id)", ",primary key(id,z)"} {
				for _, keyword := range []string{"index", "key"} {
					for _, algorithm := range []string{"", "algorithm=copy,"} {
						drop := "drop " + keyword + " ix"
						for _, clause := range []string{
							"rename column v to x," + drop + ",drop column x",
							"rename column v to x,drop column x," + drop,
							drop + ",rename column v to x,drop column x",
						} {
							name := fmt.Sprintf("%s/%s/%s/%s/%s", typ, index, pk, algorithm, clause)
							t.Run(name, func(t *testing.T) {
								mock := newCheckAlterOptimizer(t, "create table check_t(id int not null,v "+typ+",z int not null"+pk+","+index+",key keep_idx(z))")
								source := mock.ctxt.tables["check_t"]
								before := proto.Clone(source).(*planpb.TableDef)
								p, err := buildSingleStmt(mock, t, "alter table check_t "+algorithm+clause)
								require.NoError(t, err)
								alter := p.GetDdl().GetAlterTable()
								require.Equal(t, planpb.AlterTable_COPY, alter.AlgorithmType)
								def := alter.CopyTableDef
								require.Nil(t, FindColumn(def.Cols, "v"))
								require.Nil(t, FindColumn(def.Cols, "x"))
								require.NotNil(t, FindColumn(def.Cols, "id"))
								require.NotNil(t, FindColumn(def.Cols, "z"))
								require.Len(t, def.Indexes, 1)
								require.Equal(t, "keep_idx", def.Indexes[0].IndexName)
								require.False(t, alter.Options.SkipIndexesCopy["ix"])
								require.Equal(t, before, source)
							})
						}
					}
				}
			}
		}
	}
}

// The old index and a later inline UNIQUE may both use the spelling ix.
// A look-ahead DROP consumed by the old column must not retire the replacement
// in the generic constraint namespace, even for a partially surviving key.
func TestAlterCopyPairedDropReplacementConstraintNamespace(t *testing.T) {
	for _, key := range []string{"unique key ix(v)", "unique key ix(v,z)"} {
		for _, middle := range []string{"add column ix int unique", "add column IX int unique", "add column ix int unique first"} {
			t.Run(key+"/"+middle+"/ambiguous", func(t *testing.T) {
				mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key,v int,z int,"+key+",constraint ix check(z>0))")
				_, err := runOneStmt(mock, t, "alter table check_t drop column v,"+middle+",drop index ix,drop constraint ix")
				require.ErrorContains(t, err, "ambiguous")
			})
			t.Run(key+"/"+middle+"/unrelated_check", func(t *testing.T) {
				mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key,v int,z int,"+key+",constraint ix_2 check(z>0))")
				p := mustPlan(t, mock, "alter table check_t drop column v,"+middle+",drop index ix,drop constraint ix_2")
				def := p.GetDdl().GetAlterTable().CopyTableDef
				require.Len(t, def.Indexes, 1)
				require.Equal(t, "ix", indexNameKey(def.Indexes[0].IndexName))
				require.Empty(t, def.Checks)
			})
		}
	}
}

func TestAlterCopyPairedDropGenericUsesLiveIdentity(t *testing.T) {
	for _, key := range []string{"unique key ix(v)", "unique key ix(v,z)"} {
		t.Run(key+"/explicit_then_generic_replacement", func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key,v int,z int,"+key+")")
			p := mustPlan(t, mock, "alter table check_t drop column v,add column ix int unique,drop index ix,drop constraint ix")
			require.Empty(t, p.GetDdl().GetAlterTable().CopyTableDef.Indexes)
		})
		t.Run(key+"/rename_before_pair", func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key,v int,z int,"+key+",constraint ix check(z>0))")
			_, err := runOneStmt(mock, t, "alter table check_t rename column v to x,drop column x,add column ix int unique,drop index ix,drop constraint ix")
			require.ErrorContains(t, err, "ambiguous")
		})
	}
	t.Run("generic_drop_not_consumed_as_source_drop", func(t *testing.T) {
		mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key,v int,z int,unique key ix(v,z))")
		p := mustPlan(t, mock, "alter table check_t drop column v,add column ix int unique,drop constraint ix")
		def := p.GetDdl().GetAlterTable().CopyTableDef
		require.Len(t, def.Indexes, 1)
		require.Equal(t, "ix_2", def.Indexes[0].IndexName)
	})
	t.Run("same_spelling_replacement_preserves_index_binding_until_explicit_drop", func(t *testing.T) {
		mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key,v int,z int,unique key v(v,z),constraint v check(z>0))")
		_, err := runOneStmt(mock, t, "alter table check_t drop column v,add column v int unique,drop index v,drop constraint v")
		require.ErrorContains(t, err, "ambiguous")
	})
}

func TestAlterCopyPairedDropConstraintNamespaceMatrix(t *testing.T) {
	for _, key := range []string{"key ix(v)", "key ix(v,z)", "unique key ix(v)", "unique key ix(v,z)", "key ix((v+1))"} {
		for _, rename := range []bool{false, true} {
			for _, algorithm := range []string{"", "algorithm=copy,"} {
				for _, explicit := range []string{"drop index ix", "drop key `IX`"} {
					for _, inline := range []string{"add column ix int unique", "add column `IX` int unique first"} {
						for _, ambiguous := range []bool{false, true} {
							t.Run(fmt.Sprintf("%s/%t/%s/%s/%s/%t", key, rename, algorithm, explicit, inline, ambiguous), func(t *testing.T) {
								check := "ix_2"
								if ambiguous {
									check = "ix"
								}
								mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key,v int,z int,"+key+",constraint "+check+" check(z>0))")
								source := mock.ctxt.tables["check_t"]
								before := proto.Clone(source).(*planpb.TableDef)
								remove := "drop column v"
								if rename {
									remove = "rename column v to vx,drop column vx"
								}
								query := "alter table check_t " + algorithm + remove + "," + inline + "," + explicit + ",drop constraint " + check
								p, err := buildSingleStmt(mock, t, query)
								if ambiguous {
									require.ErrorContains(t, err, "ambiguous constraint name")
								} else {
									require.NoError(t, err)
									def := p.GetDdl().GetAlterTable().CopyTableDef
									require.Len(t, def.Indexes, 1)
									require.Equal(t, "ix", indexNameKey(def.Indexes[0].IndexName))
									require.True(t, def.Indexes[0].Unique)
									require.Empty(t, def.Checks)
									for _, col := range def.Cols {
										require.False(t, isFunctionalColumn(col))
									}
								}
								require.Equal(t, before, source)
							})
						}
					}
				}
			}
		}
	}
}

func TestAlterCopyPairedDropDoesNotEnableUniqueFunctionalKey(t *testing.T) {
	mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key,v int,z int)")
	_, err := runOneStmt(mock, t, "create table unsupported_t(id int primary key,v int,unique key ix((v+1)))")
	require.ErrorContains(t, err, "unsupported index which using expression as keypart")
}

func TestAlterCopyGenericIndexRetirementNamespace(t *testing.T) {
	for _, key := range []string{"unique key ix(v)", "unique key ix(v,z)"} {
		for _, rename := range []bool{false, true} {
			for _, syntax := range []string{"drop index ix", "drop constraint ix"} {
				for _, algorithm := range []string{"", "algorithm=copy,"} {
					for _, spelling := range []string{"ix", "`IX`"} {
						for _, scenario := range []string{"suffix_check", "replacement_ambiguous", "check_first", "replacement_drop"} {
							t.Run(fmt.Sprintf("%s/%t/%s/%s/%s/%s", key, rename, syntax, algorithm, spelling, scenario), func(t *testing.T) {
								checks := ""
								prefix := ""
								suffix := ""
								switch scenario {
								case "suffix_check":
									checks = ",constraint ix_2 check(z>0)"
									suffix = ",drop constraint ix_2"
								case "replacement_ambiguous":
									suffix = ",add constraint ix check(z>0),drop constraint ix"
								case "check_first":
									checks = ",constraint ix check(z>0)"
									prefix = "drop check ix,"
								case "replacement_drop":
									suffix = ",drop constraint ix"
								}
								mock := newCheckAlterOptimizer(t, "create table check_t(i int primary key,v int,z int,"+key+checks+")")
								source := mock.ctxt.tables["check_t"]
								before := proto.Clone(source).(*planpb.TableDef)
								remove := "drop column v"
								if rename {
									remove = "rename column v to vx,drop column vx"
								}
								query := "alter table check_t " + algorithm + prefix + syntax + ",add column " + spelling + " int unique," + remove + suffix
								p, err := buildSingleStmt(mock, t, query)
								if scenario == "replacement_ambiguous" {
									require.ErrorContains(t, err, "ambiguous constraint name")
								} else {
									require.NoError(t, err)
									def := p.GetDdl().GetAlterTable().CopyTableDef
									require.Empty(t, def.Checks)
									if scenario == "replacement_drop" {
										require.Empty(t, def.Indexes)
									} else {
										require.Len(t, def.Indexes, 1)
										require.Equal(t, "ix", indexNameKey(def.Indexes[0].IndexName))
										require.True(t, def.Indexes[0].Unique)
									}
								}
								require.Equal(t, before, source)
							})
						}
					}
				}
			}
		}
	}
	t.Run("generic CHECK is not the ordinary index with its name", func(t *testing.T) {
		mock := newCheckAlterOptimizer(t, "create table check_t(i int primary key,v int,z int,key ix(v),constraint ix check(z>0))")
		p, err := buildSingleStmt(mock, t, "alter table check_t drop constraint ix,add column ix int unique,drop column v")
		require.NoError(t, err)
		def := p.GetDdl().GetAlterTable().CopyTableDef
		require.Empty(t, def.Checks)
		require.Len(t, def.Indexes, 1)
		require.Equal(t, "ix_2", def.Indexes[0].IndexName)
	})
}

func TestAlterCopyGenericIndexRetirementDeferredNames(t *testing.T) {
	for _, key := range []string{"unique key ix(v)", "unique key ix(v,z)"} {
		for _, syntax := range []string{"drop index ix", "drop constraint ix"} {
			for _, pendingFirst := range []bool{false, true} {
				for _, rename := range []bool{false, true} {
					for _, ambiguous := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s/%s/pendingFirst=%t/rename=%t/ambiguous=%t", key, syntax, pendingFirst, rename, ambiguous), func(t *testing.T) {
							name := "ix_3"
							if ambiguous {
								name = "ix_2"
							}
							mock := newCheckAlterOptimizer(t, "create table check_t(i int primary key,v int,z int,"+key+",constraint "+name+" check(z>0))")
							add := "add column ix int unique,add unique(ix)"
							if pendingFirst {
								add = "add unique(ix),add column ix int unique"
							}
							remove := "drop column v"
							if rename {
								remove = "rename column v to vx,drop column vx"
							}
							p, err := buildSingleStmt(mock, t, "alter table check_t "+syntax+","+add+","+remove+",drop constraint "+name)
							if ambiguous {
								require.ErrorContains(t, err, "ambiguous constraint name")
							} else {
								require.NoError(t, err)
								def := p.GetDdl().GetAlterTable().CopyTableDef
								require.Empty(t, def.Checks)
								require.Len(t, def.Indexes, 2)
								names := make(map[string]bool)
								for _, idx := range def.Indexes {
									names[indexNameKey(idx.IndexName)] = true
									require.True(t, idx.Unique)
								}
								require.Equal(t, map[string]bool{"ix": true, "ix_2": true}, names)
							}
						})
					}
				}
			}
		}
	}
}
