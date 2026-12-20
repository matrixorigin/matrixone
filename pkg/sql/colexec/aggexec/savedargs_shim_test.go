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

package aggexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// Constructors of the SavedArgs aggregates, by their former names.

func makeOrderedPercentileExec(mp *mpool.MPool, aggID int64, isDistinct bool, param types.Type, mode orderedPercentileMode) (AggFuncExec, error) {
	return makePercentile(mp, aggID, isDistinct, param, mode)
}

func makeQuantileExactWeightedExec(mp *mpool.MPool, aggID int64, isDistinct bool, params []types.Type) (AggFuncExec, error) {
	return makeQuantileExactWeighted(mp, aggID, isDistinct, params)
}

func newMedianExec(mp *mpool.MPool, aggID int64, isDistinct bool, param types.Type) (AggFuncExec, error) {
	return makeMedian(mp, aggID, isDistinct, param)
}

func selectKthNumeric[T numeric](vals []T, k int) T {
	return selectKthFunc(vals, k, medianNumericComparator[T]())
}

func newJsonArrayAggExec(mp *mpool.MPool, info multiAggInfo) *groupAggExec {
	def, err := jsonArrayAggDef(info.argTypes)
	return mustDefExec(mp, info, def, err)
}

func newJsonObjectAggExec(mp *mpool.MPool, info multiAggInfo) *groupAggExec {
	def, err := jsonObjectAggDef(info.argTypes)
	return mustDefExec(mp, info, def, err)
}

func mustDefExec(mp *mpool.MPool, info multiAggInfo, def *AggregateDef, err error) *groupAggExec {
	if err != nil {
		panic(err)
	}
	exec, err := newGroupAggExec(mp, info.aggID, def, info.distinct)
	if err != nil {
		panic(err)
	}
	return exec
}

func newGroupConcatExec(mp *mpool.MPool, info multiAggInfo, separator string) *groupAggExec {
	def, err := groupConcatDef(info.argTypes, separator)
	return mustDefExec(mp, info, def, err)
}

// gcWrap is an executor over a bare GROUP_CONCAT runtime, for its warnings.
func gcWrap(g *groupConcat) *groupAggExec {
	return &groupAggExec{def: &AggregateDef{Runtime: g}}
}

// multiAggInfo describes an executor a test builds directly.
type multiAggInfo struct {
	aggID     int64
	distinct  bool
	argTypes  []types.Type
	retType   types.Type
	emptyNull bool
}
