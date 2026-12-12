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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

// newCountStarExec builds COUNT(*) from its definition.
func newCountStarExec(mp *mpool.MPool, aggID int64, isDistinct bool, params []types.Type) AggFuncExec {
	exec, err := newGroupAggExec(mp, aggID, countStarDef(params), isDistinct)
	if err != nil {
		panic(err)
	}
	return exec
}

// newCountColumnExec builds COUNT(x), or the count of NULL rows for
// AggIdOfCountNullRows, from its definition.
func newCountColumnExec(mp *mpool.MPool, aggID int64, isDistinct bool, params []types.Type) AggFuncExec {
	def, err := countColumnDef(params, aggID == AggIdOfCountNullRows)
	if err != nil {
		panic(err)
	}
	exec, err := newGroupAggExec(mp, aggID, def, isDistinct)
	if err != nil {
		panic(err)
	}
	return exec
}

// newDefExec builds the executor of def.
func newDefExec(mp *mpool.MPool, id int64, def *AggregateDef) *groupAggExec {
	exec, err := newGroupAggExec(mp, id, def, false)
	if err != nil {
		panic(err)
	}
	return exec
}

// defName is the name of the definition exec runs, or "" when exec does
// not run one.
func defName(exec AggFuncExec) string {
	if g, ok := exec.(*groupAggExec); ok {
		return g.def.Name
	}
	return ""
}

// makeSumAvgExec builds SUM or AVG from its definition.
func makeSumAvgExec(mp *mpool.MPool, isSum bool, aggID int64, isDistinct bool, param types.Type) AggFuncExec {
	def, err := sumAvgDef(isSum, []types.Type{param})
	if err != nil {
		panic(err)
	}
	return newDistinctDefExec(mp, aggID, def, isDistinct)
}

func newSumAvgExec[T float64 | int64 | uint64, A types.Ints | types.UInts | types.Floats | types.MoYear](
	mp *mpool.MPool, ofCheck func(T, T, T) error, isSum bool, aggID int64, isDistinct bool, param types.Type,
) AggFuncExec {
	return newDistinctDefExec(mp, aggID, sumAvgNativeDef[T, A](ofCheck, isSum, param), isDistinct)
}

func newSumAvgDecExec[A sumAvgDecimalArg, S sumAvgDecimalState](
	mp *mpool.MPool, isSum bool, aggID int64, isDistinct bool, param types.Type,
) AggFuncExec {
	return newDistinctDefExec(mp, aggID, sumAvgDecDef[A, S](isSum, param), isDistinct)
}

func newSumDecimal64FastExec(mp *mpool.MPool, isSum bool, aggID int64, isDistinct bool, param types.Type) AggFuncExec {
	return newDistinctDefExec(mp, aggID, sumDecimal64FastDef(isSum, param), isDistinct)
}

func newSumDecimal128FastExec(mp *mpool.MPool, isSum bool, aggID int64, isDistinct bool, param types.Type) AggFuncExec {
	return newDistinctDefExec(mp, aggID, sumDecimal128FastDef(isSum, param), isDistinct)
}

func newDistinctDefExec(mp *mpool.MPool, id int64, def *AggregateDef, distinct bool) *groupAggExec {
	exec, err := newGroupAggExec(mp, id, def, distinct)
	if err != nil {
		panic(err)
	}
	return exec
}

// requireKernel requires exec to run the named definition with a first
// state column of type state.
func requireKernel(t *testing.T, exec AggFuncExec, name string, state types.T) {
	t.Helper()
	g, ok := exec.(*groupAggExec)
	require.True(t, ok, "%T runs no definition", exec)
	require.Equal(t, name, g.def.Name)
	require.Equal(t, state, g.def.State[0].Type.Oid)
}

func makeVarStdDev(mp *mpool.MPool, isVar, isPop bool, aggID int64, isDistinct bool, param types.Type) AggFuncExec {
	def, err := varianceDef(isVar, isPop, param)
	if err != nil {
		panic(err)
	}
	return newDistinctDefExec(mp, aggID, def, isDistinct)
}

func makeVarPopExec(mp *mpool.MPool, aggID int64, isDistinct bool, param types.Type) AggFuncExec {
	return makeVarStdDev(mp, true, true, aggID, isDistinct, param)
}

func makeStdDevPopExec(mp *mpool.MPool, aggID int64, isDistinct bool, param types.Type) AggFuncExec {
	return makeVarStdDev(mp, false, true, aggID, isDistinct, param)
}

func newAvgTwCacheNumericExec[A numeric](mp *mpool.MPool, aggID int64, param types.Type) AggFuncExec {
	return newDistinctDefExec(mp, aggID, avgTwCacheNumericDef[A](param), false)
}

func newAvgTwCacheDecimalExec[A types.Decimal64 | types.Decimal128](mp *mpool.MPool, aggID int64, param types.Type) AggFuncExec {
	def, err := avgTwCacheDef(param)
	if err != nil {
		panic(err)
	}
	return newDistinctDefExec(mp, aggID, def, false)
}

func newAvgTwResultFloatExec(mp *mpool.MPool, aggID int64, param types.Type) AggFuncExec {
	return newDistinctDefExec(mp, aggID, avgTwResultFloatDef(param), false)
}

func newAvgTwResultDecimalExec(mp *mpool.MPool, aggID int64, param types.Type) AggFuncExec {
	return newDistinctDefExec(mp, aggID, avgTwResultDecimalDef(param), false)
}

func makeAvgTwCacheExec(mp *mpool.MPool, aggID int64, param types.Type) (AggFuncExec, error) {
	def, err := avgTwCacheDef(param)
	if err != nil {
		return nil, err
	}
	return newGroupAggExec(mp, aggID, def, false)
}

func makeAvgTwResultExec(mp *mpool.MPool, aggID int64, param types.Type) (AggFuncExec, error) {
	def, err := avgTwResultDef(param)
	if err != nil {
		return nil, err
	}
	return newGroupAggExec(mp, aggID, def, false)
}
