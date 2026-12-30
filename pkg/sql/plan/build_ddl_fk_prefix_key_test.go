// Copyright 2021 - 2022 Matrix Origin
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
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

func fkPrefixParams(t *testing.T, names []string, mask int, v2 bool) string {
	t.Helper()
	var legacy []string
	prefixes := map[string]int{}
	for i, name := range names {
		if mask&(1<<i) != 0 {
			prefixes[name] = 2 + i
			legacy = append(legacy, fmt.Sprintf("%s:%d", name, 2+i))
		}
	}
	params := map[string]string{}
	if v2 {
		raw, err := json.Marshal(prefixes)
		require.NoError(t, err)
		params[catalog.IndexAlgoParamPrefixLengthsV2] = string(raw)
	} else {
		params[catalog.IndexAlgoParamPrefixLengths] = strings.Join(legacy, ",")
	}
	out, err := catalog.IndexParamsMapToJsonString(params)
	require.NoError(t, err)
	return out
}

func TestFKReferencedPrefixLengthEligibilityAndRebind(t *testing.T) {
	ctx := newTestCompiler(t, true)
	ctx.SetContext(context.Background())
	for size := 2; size <= 6; size++ {
		names := make([]string, size)
		cols := make([]*ColDef, size)
		for i := range names {
			names[i] = fmt.Sprintf("c%d", i)
			cols[i] = &ColDef{ColId: uint64(i + 1), Name: names[i], Typ: pbplan.Type{Id: int32(types.T_varchar), Width: 20}}
		}
		for mask := 0; mask < 1<<size; mask++ {
			for width := 1; width <= size; width++ {
				for _, v2 := range []bool{false, true} {
					for _, alternate := range []bool{false, true} {
						t.Run(fmt.Sprintf("parts=%d/mask=%d/ref=%d/v2=%t/alternate=%t", size, mask, width, v2, alternate), func(t *testing.T) {
							referred := names[:width]
							ids := make([]uint64, width)
							for i := range ids {
								ids[i] = uint64(i + 1)
							}
							prefix := &IndexDef{IndexName: "a_prefix", Unique: true, Parts: append([]string(nil), names...), IndexAlgoParams: fkPrefixParams(t, names, mask, v2)}
							indexes := []*IndexDef{prefix}
							if alternate {
								indexes = append(indexes, &IndexDef{IndexName: "z_full", Unique: true, Parts: append([]string(nil), names...)})
							}
							surviving := &TableDef{Name: "parent", TblId: 77, Cols: cols, Indexes: indexes}
							eligible := mask&((1<<width)-1) == 0
							wantName, wantOK := "", false
							if eligible {
								wantName, wantOK = "a_prefix", true
							} else if alternate {
								wantName, wantOK = "z_full", true
							}
							got, ok := selectForeignKeyReferencedIndex(surviving, referred)
							require.Equal(t, wantOK, ok)
							require.Equal(t, wantName, got)
							_, preferred := selectForeignKeyReferencedIndex(surviving, referred, "a_prefix")
							require.Equal(t, eligible, preferred)
							require.Equal(t, eligible, foreignKeyReferencedIndexCovered(surviving, "a_prefix", referred))
							// Existing historical binding can be retained as-is, but
							// a different binding must be newly eligible.
							require.True(t, ForeignKeyReferencedIndexMatches(surviving, ids, "a_prefix"))
							healed, changed, valid := HealedForeignKeyReferencedIndex(surviving, ids, "removed")
							require.Equal(t, wantOK, valid)
							require.Equal(t, wantOK, changed)
							require.Equal(t, wantName, healed)
							parent := &TableDef{Name: "parent", TblId: 77, Cols: cols, RefChildTbls: []uint64{0}, Fkeys: []*pbplan.ForeignKeyDef{{Name: "fk", ForeignTbl: 0, ForeignCols: ids, ReferencedIndexName: "old_full"}}, Indexes: append([]*IndexDef{{IndexName: "old_full", Unique: true, Parts: names}}, indexes...)}
							rebind, err := resolveForeignKeyBoundIndexDrops(ctx, parent, "old_full", names, true, surviving, nil)
							if wantOK {
								require.NoError(t, err)
								require.Len(t, rebind, 1)
								require.Equal(t, wantName, rebind[0].newIndexName)
							} else {
								require.True(t, moerr.IsMoErrCode(err, moerr.ErrDropIndexNeededInForeignKey), err)
								require.Empty(t, rebind)
							}
						})
					}
				}
			}
		}
	}
}

func TestFKPrefixLengthAuthoredVersusHistorical(t *testing.T) {
	typ := pbplan.Type{Id: int32(types.T_varchar), Width: 10}
	for _, historical := range []bool{false, true} {
		for _, name := range []string{"", "prefix", "missing"} {
			for _, full := range []bool{false, true} {
				t.Run(fmt.Sprintf("historical=%t/name=%s/full=%t", historical, name, full), func(t *testing.T) {
					parent := &TableDef{Name: "parent", TblId: 77, Cols: []*ColDef{{Name: "x", ColId: 1, Typ: typ}}, Indexes: []*IndexDef{{IndexName: "prefix", Unique: true, Parts: []string{"x"}, IndexAlgoParams: fkPrefixParams(t, []string{"x"}, 1, false)}}}
					if full {
						parent.Indexes = append(parent.Indexes, &IndexDef{IndexName: "full", Unique: true, Parts: []string{"x"}})
					}
					data := &FkData{Def: &pbplan.ForeignKeyDef{Name: "f", ReferencedIndexName: name}, ParentTableName: "parent", Cols: &pbplan.FkColName{Cols: []string{"c"}}, ColsReferred: &pbplan.FkColName{Cols: []string{"x"}}, ColTyps: map[int]*pbplan.Type{0: &typ}, preserveHistoricalPrefix: historical}
					err := checkForeignKeyColumns(context.Background(), data, parent)
					if historical && name == "prefix" {
						require.NoError(t, err)
						require.Equal(t, "prefix", data.Def.ReferencedIndexName)
					} else if full {
						require.NoError(t, err)
						require.Equal(t, "full", data.Def.ReferencedIndexName)
					} else if historical && name == "" {
						require.NoError(t, err)
						require.Equal(t, "prefix", data.Def.ReferencedIndexName)
					} else {
						require.Error(t, err)
					}
				})
			}
		}
	}
}
