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

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// COPY retirement must use the same full-length referenced-key eligibility
// as the ordinary index planner. A lexically earlier prefix-only index can
// remain stored but cannot stand in for a removed full binding.
func TestAlterCopyPairedForeignKeyPrefixEligibility(t *testing.T) {
	for _, self := range []bool{false, true} {
		for _, legacy := range []bool{false, true} {
			for _, reverse := range []bool{false, true} {
				for _, clause := range []string{"prefix-only", "existing", "add-before", "add-after", "readd-cover", "readd-prefix", "trailing-prefix"} {
					t.Run(fmt.Sprintf("self=%t/legacy=%t/reverse=%t/%s", self, legacy, reverse, clause), func(t *testing.T) {
						definition := "create table check_t(id int primary key,a varchar(20) not null,b int not null,d varchar(20) not null,ref varchar(20),unique key uk_a_b(a,b),unique key aa_prefix(a(2))"
						if clause == "existing" {
							definition += ",unique key uk_z(a)"
						}
						definition += ")"
						mock := newCheckAlterOptimizer(t, definition)
						parent := mock.ctxt.tables["check_t"]
						a := FindColumn(parent.Cols, "a")
						ref := FindColumn(parent.Cols, "ref")
						require.NotNil(t, a)
						require.NotNil(t, ref)
						fk := &planpb.ForeignKeyDef{Name: "fk_review3", ForeignTbl: parent.TblId, ForeignCols: []uint64{a.ColId}, ReferencedIndexName: "uk_a_b", Cols: []uint64{ref.ColId}}
						if legacy {
							fk.ReferencedIndexName = ""
						}
						if self {
							fk.ForeignTbl = 0
							parent.RefChildTbls = []uint64{0}
							parent.Fkeys = []*planpb.ForeignKeyDef{fk}
						} else {
							child := &TableDef{Name: "fk_review3_child", DbName: mock.ctxt.DefaultDatabase(), TblId: 25388, Fkeys: []*planpb.ForeignKeyDef{fk}}
							parent.RefChildTbls = []uint64{child.TblId}
							mock.ctxt.tables[child.Name] = child
							mock.ctxt.objects[child.Name] = &ObjectRef{SchemaName: child.DbName, ObjName: child.Name}
							mock.ctxt.id2name[child.TblId] = child.Name
						}
						drops := "drop index uk_a_b,drop column b"
						if reverse {
							drops = "drop column b,drop index uk_a_b"
						}
						switch clause {
						case "add-before":
							drops = "add unique key uk_z(a)," + drops
						case "add-after":
							drops += ",add unique key uk_z(a)"
						case "readd-cover":
							drops += ",add unique key uk_a_b(a)"
						case "readd-prefix":
							drops += ",add unique key uk_a_b(a(3))"
						case "trailing-prefix":
							drops += ",add unique key uk_z(a,d(2))"
						}
						p, err := buildSingleStmt(mock, t, "alter table check_t algorithm=copy,"+drops)
						reject := legacy || clause == "prefix-only" || clause == "readd-prefix"
						if reject {
							require.Error(t, err)
							require.True(t, moerr.IsMoErrCode(err, moerr.ErrDropIndexNeededInForeignKey), err.Error())
							return
						}
						require.NoError(t, err)
						alter := p.GetDdl().GetAlterTable()
						require.NotNil(t, alter.CopyTableDef)
						want := "uk_z"
						if clause == "readd-cover" {
							want = "uk_a_b"
						}
						var updates []string
						for _, s := range alter.UpdateFkSqls {
							if strings.Contains(s, "referenced_index_name") && strings.Contains(s, "fk_review3") {
								updates = append(updates, s)
							}
						}
						require.Len(t, updates, 1)
						require.Contains(t, updates[0], want)
						if self {
							require.Contains(t, updates[0], "'check_t'")
							require.NotContains(t, updates[0], alter.CopyTableDef.Name)
							require.Equal(t, want, alter.CopyTableDef.Fkeys[0].ReferencedIndexName)
						} else {
							require.Contains(t, updates[0], "fk_review3_child")
						}
						require.Nil(t, FindColumn(alter.CopyTableDef.Cols, "b"))
					})
				}
			}
		}
	}
}
