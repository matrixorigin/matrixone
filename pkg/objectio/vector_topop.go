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

package objectio

import (
	"math"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

// NewVectorIndexTopOp returns the vector Top-N of param, ordered by a distance function
// of a column and a vector literal, or nil when param has none.
func NewVectorIndexTopOp(param *plan.IndexReaderParam, stats *IndexReaderTopStats) *IndexReaderTopOp {
	limit, ok := IndexParamLimit(param)
	if !ok || param.OrderBy[0].Expr.GetCol() != nil {
		return nil
	}
	return newVectorIndexTopOp(param, limit, stats)
}

// IndexParamLimit returns the Top-N limit of param, when it has an order and a valid limit.
func IndexParamLimit(param *plan.IndexReaderParam) (uint64, bool) {
	if param == nil || len(param.OrderBy) == 0 || param.OrderBy[0] == nil ||
		param.OrderBy[0].Expr == nil || param.Limit == nil {
		return 0, false
	}
	limitLiteral := param.Limit.GetLit()
	if limitLiteral == nil || limitLiteral.Isnull {
		return 0, false
	}
	limitValue, ok := limitLiteral.Value.(*plan.Literal_U64Val)
	if !ok || limitValue.U64Val == 0 || limitValue.U64Val > uint64(^uint(0)>>1) {
		return 0, false
	}
	return limitValue.U64Val, true
}

func newVectorIndexTopOp(param *plan.IndexReaderParam, limit uint64, stats *IndexReaderTopStats) *IndexReaderTopOp {
	orderFunc := param.OrderBy[0].Expr.GetF()
	if orderFunc == nil || len(orderFunc.Args) != 2 {
		return nil
	}

	col := orderFunc.Args[0].GetCol()
	if col == nil {
		return nil
	}

	vecLiteral := orderFunc.Args[1].GetLit()
	if vecLiteral == nil {
		return nil
	}
	numVec := vecLiteral.GetVecVal()
	if len(numVec) == 0 {
		return nil
	}

	metricType, ok := metric.DistFuncNameToMetricType[orderFunc.GetFunc().GetObjName()]
	if !ok {
		return nil
	}

	indexTop := &IndexReaderTopOp{
		Typ:          types.T(orderFunc.Args[0].Typ.Id),
		MetricType:   metricType,
		ColPos:       col.ColPos,
		NumVec:       []byte(numVec),
		Limit:        limit,
		OrderedLimit: false,
		Desc:         param.OrderBy[0].Flag&plan.OrderBySpec_DESC != 0,
		Stats:        stats,
	}

	if param.DistRange != nil {
		indexTop.LowerBoundType = param.DistRange.LowerBoundType
		indexTop.UpperBoundType = param.DistRange.UpperBoundType
		if !validBoundType(indexTop.LowerBoundType) || !validBoundType(indexTop.UpperBoundType) {
			return nil
		}
		if indexTop.LowerBoundType != plan.BoundType_UNBOUNDED {
			var valid bool
			indexTop.LowerBound, valid = plan.GetLiteralFloat64(param.DistRange.LowerBound)
			if !valid {
				return nil
			}
		}
		if indexTop.UpperBoundType != plan.BoundType_UNBOUNDED {
			var valid bool
			indexTop.UpperBound, valid = plan.GetLiteralFloat64(param.DistRange.UpperBound)
			if !valid {
				return nil
			}
		}

		if param.OrigFuncName == metric.DistFn_L2sqDistance {
			// l2_distance_sq exposes the squared distance itself, float32-rounded
			// (DistanceTransformIvfflat), while this gate compares the raw float64 square. Widen
			// the bound to the adjacent float32 so the gate stays a superset of the predicate --
			// without squaring, since an l2sq bound is already in the squared domain. The exact
			// source-domain post-filter removes the extra candidates.
			if indexTop.LowerBoundType != plan.BoundType_UNBOUNDED {
				if indexTop.LowerBound <= 0 {
					// see the L2 case: a squared distance is non-negative, so a bound of 0 or below
					// excludes nothing here and the post-filter enforces an exclusive `> 0`.
					indexTop.LowerBoundType = plan.BoundType_UNBOUNDED
					indexTop.LowerBound = 0
				} else {
					indexTop.LowerBound = F32BoundOutward(indexTop.LowerBound, math.Inf(-1))
				}
			}
			if indexTop.UpperBoundType != plan.BoundType_UNBOUNDED && indexTop.UpperBound >= 0 {
				indexTop.UpperBound = F32BoundOutward(indexTop.UpperBound, math.Inf(1))
			}
		} else if param.OrigFuncName == metric.DistFn_L2Distance {
			// Vector distances are a float32 domain for every base type (usearch/cuvs return float32,
			// and the scalar l2_distance matches), so the L2 bound must be widened to the next float32
			// before squaring -- otherwise the squared f64 gate is off by ~1e-6 from the float32
			// distance a row is actually gated on and drops a boundary row (#29040).
			if indexTop.LowerBoundType != plan.BoundType_UNBOUNDED {
				if indexTop.LowerBound <= 0 {
					// L2 distance is non-negative, so a lower bound of 0 or below cannot exclude any
					// candidate in the squared superset gate (every squared distance is >= 0). It must
					// be treated as unbounded: widening a 0 bound outward and squaring it turns it
					// POSITIVE (~1.96e-90), which would then reject an exact-zero distance even though
					// `l2_distance(...) >= 0` must include it (#29040). The exact source-domain
					// post-filter still enforces a `> 0` exclusive lower bound.
					indexTop.LowerBoundType = plan.BoundType_UNBOUNDED
					indexTop.LowerBound = 0
				} else {
					indexTop.LowerBound = SquareL2BoundOutward(indexTop.LowerBound, math.Inf(-1))
				}
			}
			if indexTop.UpperBoundType != plan.BoundType_UNBOUNDED && indexTop.UpperBound >= 0 {
				indexTop.UpperBound = SquareL2BoundOutward(indexTop.UpperBound, math.Inf(1))
			}
		}
	}

	// Avoid eager O(limit) allocation; blockio grows the heap as rows are accepted.
	indexTop.DistHeap = nil
	return indexTop
}

// SquareL2BoundOutward keeps the squared-distance storage gate a superset of
// the original L2 predicate. The source-domain filter removes any boundary
// false positives introduced by this widening.
//
// Vector distances are a float32 domain for every base type (usearch/cuvs return
// float32, and MO's scalar l2_distance matches), so the block distance a row is
// gated on is float32(sqrt(sq)). The L2 bound is therefore first widened to the
// adjacent float32 before squaring; comparing it against a squared bound nudged
// only one float64 ULP would leave a ~1e-6 gap that drops a boundary row. The
// exact source-domain post-filter still removes the extra candidates (#29040).
func SquareL2BoundOutward(bound, direction float64) float64 {
	b := F32BoundOutward(bound, direction)
	return math.Nextafter(b*b, direction)
}

// F32BoundOutward returns the adjacent float32 outward from bound. A row is gated on a distance
// this repo exposes in the float32 domain, so a bound compared against a raw float64 must first
// step past that rounding.
func F32BoundOutward(bound, direction float64) float64 {
	return float64(math.Nextafter32(float32(bound), float32(direction)))
}

func validBoundType(boundType plan.BoundType) bool {
	return boundType == plan.BoundType_UNBOUNDED ||
		boundType == plan.BoundType_INCLUSIVE ||
		boundType == plan.BoundType_EXCLUSIVE
}
