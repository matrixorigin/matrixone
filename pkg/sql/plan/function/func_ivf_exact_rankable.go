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

package function

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/storage"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func ivfExactRankableOverloads() []overload {
	// typeswitch:partial IVF-FLAT DDL does not accept vecf8 or vecf4 base columns.
	oids := [...]types.T{types.T_array_float32, types.T_array_float64, types.T_array_bf16,
		types.T_array_float16, types.T_array_int8, types.T_array_uint8}
	res := make([]overload, len(oids))
	for i, oid := range oids {
		res[i] = overload{
			overloadId: i,
			args:       []types.T{oid, oid, types.T_uint16, types.T_varchar, types.T_float64, types.T_float64},
			retType:    func([]types.Type) types.Type { return types.T_bool.ToType() },
			newOp:      func() executeLogicOfOverload { return ivfExactRankable },
		}
	}
	return res
}

// An index storage rejection alone says nothing about the exact SQL score.
// Check the score only on that exceptional path. Do not mask errors for
// storable rows, or non-overflow errors (e.g. dimension mismatch) on any row.
func ivfExactRankable(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int) error {
	if length == 0 {
		return nil
	}
	values := vector.GenerateFunctionStrParameter(args[0])
	queries := vector.GenerateFunctionStrParameter(args[1])
	metrics := vector.GenerateFunctionFixedTypeParameter[uint16](args[2])
	quantization := vector.GenerateFunctionStrParameter(args[3])
	minima := vector.GenerateFunctionFixedTypeParameter[float64](args[4])
	maxima := vector.GenerateFunctionFixedTypeParameter[float64](args[5])
	out := vector.MustFunctionResult[bool](result)
	constConfig := args[3].IsConst() && args[4].IsConst() && args[5].IsConst()
	oid := args[0].GetType().Oid
	var s storage.Storage
	var score func([]byte, []byte) (float64, error)
	for row := uint64(0); row < uint64(length); row++ {
		if row == 0 || !constConfig {
			q, null := quantization.GetStrValue(row)
			min, noMin := minima.GetValue(row)
			max, noMax := maxima.GetValue(row)
			if null {
				return moerr.NewInternalErrorNoCtx("missing IVF ranking quantization")
			}
			s = storage.NewStorage(oid, functionUtil.QuickBytesToStr(q), min, max, !noMin && !noMax)
		}
		v, null := values.GetStrValue(row)
		q, queryNull := queries.GetStrValue(row)
		keep := true
		if !null && !queryNull {
			if err := s.Check(v); err != nil {
				if _, ignored := vectorindex.UnstorableCode(err); !ignored {
					return err
				}
				m, nullMetric := metrics.GetValue(row)
				if nullMetric {
					return moerr.NewInternalErrorNoCtx("missing IVF ranking metric")
				}
				metricType := metric.MetricType(m)
				if score == nil || !args[2].IsConst() {
					score, err = ivfSQLDistance(oid, metricType)
					if err != nil {
						return err
					}
				}
				if _, err := score(v, q); err != nil {
					if !metric.IsDistanceOverflow(err, metricType) {
						return err
					}
					keep = false
				}
			}
		}
		if err := out.Append(keep, false); err != nil {
			return err
		}
	}
	return nil
}

func ivfSQLDistance(oid types.T, m metric.MetricType) (func([]byte, []byte) (float64, error), error) {
	// typeswitch:partial Only IVF-FLAT's supported base vector types reach this fallback.
	switch oid {
	case types.T_array_float32:
		return byteSQLDistance(nativeSQLDistance[float32](m))
	case types.T_array_float64:
		return byteSQLDistance(nativeSQLDistance[float64](m))
	case types.T_array_bf16:
		return byteSQLDistance(narrowSQLDistance[types.BF16](m, m == metric.Metric_L2Distance))
	case types.T_array_float16:
		return byteSQLDistance(narrowSQLDistance[types.Float16](m, m == metric.Metric_L2Distance))
	case types.T_array_int8:
		return byteSQLDistance(narrowSQLDistance[int8](m, m == metric.Metric_L2Distance))
	case types.T_array_uint8:
		return byteSQLDistance(narrowSQLDistance[uint8](m, m == metric.Metric_L2Distance))
	default:
		return nil, moerr.NewInternalErrorNoCtx("unsupported IVF ranking vector type")
	}
}

func byteSQLDistance[T types.ArrayElement](score func([]T, []T) (float64, error), err error) (func([]byte, []byte) (float64, error), error) {
	if err != nil {
		return nil, err
	}
	return func(x, y []byte) (float64, error) {
		return score(types.BytesToArray[T](x), types.BytesToArray[T](y))
	}, nil
}

func nativeSQLDistance[T types.RealNumbers](m metric.MetricType) (func([]T, []T) (float64, error), error) {
	switch m {
	case metric.Metric_L2Distance:
		return arrayL2Distance[T], nil
	case metric.Metric_L2sqDistance:
		return arrayL2DistanceSq[T], nil
	case metric.Metric_InnerProduct:
		return arrayInnerProduct[T], nil
	case metric.Metric_CosineDistance:
		return arrayCosineDistance[T], nil
	case metric.Metric_L1Distance:
		return arrayL1Distance[T], nil
	default:
		return nil, moerr.NewInternalErrorNoCtx("unsupported IVF ranking metric")
	}
}
