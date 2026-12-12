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

package aggexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func init() {
	RegisterAggregate(AggIdOfAny, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		if len(args) != 1 {
			return nil, moerr.NewInternalErrorNoCtx("any_value takes one argument")
		}
		return anyValueDef(args[0]), nil
	}))
}

// anyValueDef keeps the first non-NULL value of each group.
func anyValueDef(param types.Type) *AggregateDef {
	def := &AggregateDef{
		Args:   []types.Type{param},
		Result: param,
		State:  []StateColumn{{Type: param, Init: InitNull}},
		Step: func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			for i, grp := range groups {
				if grp == GroupNotMatched {
					continue
				}
				idx := offset + i
				if args[0].IsNull(uint64(idx)) {
					continue
				}
				x, y := s.Pos(grp - 1)
				to := s.Column(x, 0)
				if to.IsNull(uint64(y)) {
					if err := to.SetRawBytesAtFromAndUnsetNull(y, args[0], idx, s.MPool()); err != nil {
						return err
					}
				}
			}
			return nil
		},
		Combine: func(dst *States, groups []uint64, src *States, srcOffset int) error {
			for i, grp := range groups {
				if grp == GroupNotMatched {
					continue
				}
				x2, y2 := src.Pos(uint64(srcOffset + i))
				from := src.Column(x2, 0)
				if from.IsNull(uint64(y2)) {
					continue
				}
				x1, y1 := dst.Pos(grp - 1)
				to := dst.Column(x1, 0)
				if !to.IsNull(uint64(y1)) {
					continue
				}
				// The vector copies the value first when from is to.
				if err := to.SetRawBytesAtFromAndUnsetNull(y1, from, y2, dst.MPool()); err != nil {
					return err
				}
			}
			return nil
		},
	}
	if param.IsVarlen() {
		def.Props.VarlenaGrowth = GrowthArgBytes
	}
	return def
}
