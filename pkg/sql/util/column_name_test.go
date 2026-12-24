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

package util

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

func TestResolveTableColumn(t *testing.T) {
	const none = int32(-1)
	for _, tc := range []struct {
		label string
		cols  []string
		name  string
		want  int32
	}{
		{"unqualified", []string{"pad", "d"}, "d", 1},
		{"alias", []string{"pad", "d"}, "e.d", 1},
		{"alias with one dot", []string{"pad", "d"}, "e_1.1.d", 1},
		{"alias with several dots", []string{"pad", "d"}, "a.b.c..d", 1},
		{"alias equals the column", []string{"pad", "d"}, "d.d", 1},
		{"empty alias", []string{"pad", "d"}, ".d", 1},

		{"unqualified dotted column", []string{"pad", "x.d"}, "x.d", 1},
		{"dotted column", []string{"pad", "x.d"}, "e.x.d", 1},
		{"dotted alias and column", []string{"pad", "x.d"}, "e_1.1.x.d", 1},
		{"column with several dots", []string{"pad", "x.y.d"}, "e.x.y.d", 1},
		{"dotted column beside its end", []string{"pad", "d", "x.d"}, "e.x.d", 2},
		{"end of a dotted column", []string{"pad", "d", "x.d"}, "e.d", 1},
		{"unqualified column or alias", []string{"pad", "d", "e.d"}, "e.d", none},

		{"upper case column", []string{"pad", "d"}, "E.D", 1},
		{"upper case alias", []string{"pad", "d"}, "E_1.X.d", 1},
		{"upper case dotted column", []string{"pad", "x.d"}, "E.X.D", 1},

		{"unknown", []string{"pad", "d"}, "missing", none},
		{"unknown of an alias", []string{"pad", "d"}, "e_1.1.missing", none},
		{"part of a column name", []string{"pad", "x.d"}, "e.d", none},
		{"column is the alias", []string{"pad", "d"}, "d.missing", none},
		{"no name", []string{"pad", "d"}, "", none},
		{"only an alias", []string{"pad", "d"}, "pad.", none},
		{"no columns", nil, "e.d", none},
	} {
		t.Run(tc.label, func(t *testing.T) {
			def := &plan.TableDef{Name2ColIndex: map[string]int32{}}
			for i, col := range tc.cols {
				def.Cols = append(def.Cols, &plan.ColDef{Name: col})
				def.Name2ColIndex[col] = int32(i)
			}
			for _, def := range []*plan.TableDef{def, {Name2ColIndex: def.Name2ColIndex}, {Cols: def.Cols}} {
				pos, ok := ResolveTableColumn(def, tc.name)
				require.Equal(t, tc.want != none, ok)
				if ok {
					require.Equal(t, tc.want, pos)
				}
			}
		})
	}

	_, ok := ResolveTableColumn(nil, "d")
	require.False(t, ok)
	// A damaged index must not lead out of the columns.
	for _, pos := range []int32{-1, 1} {
		_, ok = ResolveTableColumn(&plan.TableDef{
			Cols: []*plan.ColDef{{Name: "d"}}, Name2ColIndex: map[string]int32{"d": pos},
		}, "e.d")
		require.False(t, ok)
	}
}
