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
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func TestRenameIndexReplay(t *testing.T) {
	const prefix = "alter table constraint_test.single_idx_t rename index idx_val to "
	t.Run("include member binding", func(t *testing.T) {
		idx := makeIvfIncludeAlterIndexDefForTable("reused", catalog.SystemSI_IVFFLAT_TblType_Entries, "back'1", []string{"title"})
		sqls, err := renameIncludedColumnsForAlgo(&plan.TableDef{TblId: 12, Indexes: []*plan.IndexDef{idx}}, idx.IndexAlgo, "title", "headline")
		require.NoError(t, err)
		require.Empty(t, sqls)
		require.Equal(t, "back'1", idx.IndexTableName)
		require.Equal(t, []string{"headline"}, idx.IncludedColumns)
		require.Contains(t, idx.IndexAlgoParams, "headline")
	})
	t.Run("all fulltext fields", func(t *testing.T) {
		idx := &plan.IndexDef{IndexName: "ft", IndexTableName: "hidden", Parts: []string{"body"}, IncludedColumns: []string{"id"},
			Option: &plan.IndexOption{CreateExtraTable: true, ParserName: "ngram", NgramTokenSize: 3}}
		cloned := DeepCopyIndexDef(idx)
		require.Equal(t, idx, cloned)
		require.NotSame(t, idx.Option, cloned.Option)
	})
	for _, s := range []string{"x", "界", "`"} {
		for _, mode := range []string{"inplace", "copy"} {
			t.Run(mode+s, func(t *testing.T) {
				valid := sqlquote.Ident(strings.Repeat(s, 64))
				over := sqlquote.Ident(strings.Repeat(s, 65))
				suffix := ", algorithm=" + mode
				_, err := buildSingleStmt(NewMockOptimizer(false), t, prefix+valid+suffix)
				require.NoError(t, err)
				for _, clause := range []string{over, over + ", rename key " + over + " to short_idx"} {
					_, err = buildSingleStmt(NewMockOptimizer(false), t, prefix+clause+suffix)
					var e *moerr.Error
					require.ErrorAs(t, err, &e)
					require.Equal(t, moerr.ER_TOO_LONG_IDENT, e.MySQLCode())
				}
			})
		}
	}
	t.Run("dotted I collision", func(t *testing.T) {
		_, err := buildSingleStmt(NewMockOptimizer(false), t, "alter table constraint_test.single_idx_t add index i(id), rename key idx_val to `İ`")
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDuplicateKey), "%v", err)
	})
	t.Run("ambiguous historical spelling", func(t *testing.T) {
		indexes := []*plan.IndexDef{{IndexName: "Ab"}, {IndexName: "aB"}}
		_, ok := resolveIndexName(indexes, "ab")
		require.False(t, ok)
		name, ok := resolveIndexName(indexes, "aB")
		require.True(t, ok)
		require.Equal(t, "aB", name)
	})
}
