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

import "github.com/matrixorigin/matrixone/pkg/pb/plan"

// WindowMode says how a window operator may evaluate an aggregate over a
// frame that is the whole partition.
type WindowMode uint8

const (
	// WindowPerRow builds the aggregate's state for each output row.
	WindowPerRow WindowMode = iota
	// WindowFullPartition evaluates the aggregate once per partition and
	// gives every row the result: the aggregate has no per-row side effects
	// when every row sees the same complete frame. It evaluates the
	// partitions the requested output rows need.
	WindowFullPartition
	// WindowAllPartitions is WindowFullPartition, but evaluates every
	// partition of the batch at once, as the ordered-set aggregates always
	// have.
	WindowAllPartitions
)

// EvaluatesFullPartition reports whether a window evaluates the aggregate
// once per partition when the frame is the whole partition.
func (m WindowMode) EvaluatesFullPartition() bool {
	return m == WindowFullPartition || m == WindowAllPartitions
}

// AggregateTraits are what the planner, compile and the operators need to
// know about an aggregate, whatever its argument types. They replace the
// rules that recognized an aggregate by its name. A rewrite that is about one
// builtin (COUNT(*) witnesses, MIN/MAX from statistics) still checks its id.
type AggregateTraits struct {
	// EmptyResult is the result of a group without input rows.
	EmptyResult EmptyResultKind
	// OrderSensitive: the result depends on the order of the input rows, so
	// a plan must keep the order the query gives them.
	OrderSensitive bool
	// SingleStage: the aggregate runs in one stage, on one worker. Its
	// partial states cannot be merged. An aggregate with an ORDER BY in its
	// configuration is single-stage as well.
	SingleStage bool
	// DistinctMerges: partial states of the DISTINCT form merge exactly, so
	// it can run in two stages. Every other DISTINCT aggregate runs in one.
	DistinctMerges bool
	// WindowMode: how a window evaluates the aggregate over a whole
	// partition.
	WindowMode WindowMode
}

// unknownAggregateTraits are the traits of an aggregate without an entry:
// whatever it computes, these keep a plan correct. Its input order is kept,
// it runs in one stage, and no rewrite synthesizes its empty result.
var unknownAggregateTraits = AggregateTraits{
	EmptyResult:    EmptyResultUnsupported,
	OrderSensitive: true,
	SingleStage:    true,
}

var aggregateTraits = map[int64]AggregateTraits{
	AggIdOfCountColumn:  {EmptyResult: EmptyResultZero, DistinctMerges: true, WindowMode: WindowFullPartition},
	AggIdOfCountStar:    {EmptyResult: EmptyResultZero, WindowMode: WindowFullPartition},
	AggIdOfMin:          {EmptyResult: EmptyResultNull, WindowMode: WindowFullPartition},
	AggIdOfMax:          {EmptyResult: EmptyResultNull, WindowMode: WindowFullPartition},
	AggIdOfSum:          {EmptyResult: EmptyResultNull, WindowMode: WindowFullPartition},
	AggIdOfAvg:          {EmptyResult: EmptyResultNull, WindowMode: WindowFullPartition},
	AggIdOfAvgTwCache:   {EmptyResult: EmptyResultUnsupported},
	AggIdOfAvgTwResult:  {EmptyResult: EmptyResultUnsupported},
	AggIdOfAny:          {EmptyResult: EmptyResultNull},
	AggIdOfMaxBy:        {EmptyResult: EmptyResultNull},
	AggIdOfMaxByNonNull: {EmptyResult: EmptyResultNull},

	AggIdOfBitAnd: {EmptyResult: EmptyResultAllBitsSet},
	AggIdOfBitOr:  {EmptyResult: EmptyResultZero},
	AggIdOfBitXor: {EmptyResult: EmptyResultZero},

	AggIdOfVarPop:       {EmptyResult: EmptyResultNull},
	AggIdOfVarSample:    {EmptyResult: EmptyResultNull},
	AggIdOfStdDevPop:    {EmptyResult: EmptyResultNull},
	AggIdOfStdDevSample: {EmptyResult: EmptyResultNull},

	AggIdOfGroupConcat:   {EmptyResult: EmptyResultNull, OrderSensitive: true},
	AggIdOfJsonArrayAgg:  {EmptyResult: EmptyResultNull, OrderSensitive: true},
	AggIdOfJsonObjectAgg: {EmptyResult: EmptyResultNull, OrderSensitive: true},

	AggIdOfMedian:                {EmptyResult: EmptyResultNull, WindowMode: WindowAllPartitions},
	AggIdOfApproxPercentile:      {EmptyResult: EmptyResultNull, WindowMode: WindowAllPartitions},
	AggIdOfPercentileCont:        {EmptyResult: EmptyResultNull, SingleStage: true, WindowMode: WindowAllPartitions},
	AggIdOfPercentileDisc:        {EmptyResult: EmptyResultNull, SingleStage: true, WindowMode: WindowAllPartitions},
	AggIdOfQuantileExactWeighted: {EmptyResult: EmptyResultNull, SingleStage: true, WindowMode: WindowAllPartitions},

	AggIdOfApproxCount:         {EmptyResult: EmptyResultZero},
	AggIdOfApproxCountDistinct: {EmptyResult: EmptyResultZero},
	AggIdOfHllAdd:              {EmptyResult: EmptyResultUnsupported},
	AggIdOfHllMerge:            {EmptyResult: EmptyResultUnsupported},
	AggIdOfBitmapConstruct:     {EmptyResult: EmptyResultUnsupported, WindowMode: WindowFullPartition},
	AggIdOfBitmapOr:            {EmptyResult: EmptyResultUnsupported, WindowMode: WindowFullPartition},
	AggIdOfVectorMatmul:        {EmptyResult: EmptyResultUnsupported},
	// A user-defined aggregate's call traits are udaTraits; without its
	// configuration, the traits that keep any plan correct, and its window
	// mode.
	AggIdOfUda: {EmptyResult: EmptyResultUnsupported, OrderSensitive: true, SingleStage: true,
		WindowMode: WindowFullPartition},
}

// TraitsOfCall returns the traits of a call of aggregate id with config:
// those of a user-defined aggregate depend on its definition, which its
// configuration carries; any other's are TraitsOf(id).
func TraitsOfCall(id int64, config *plan.AggregateConfig) AggregateTraits {
	if id == AggIdOfUda {
		if uda := config.GetUda(); uda != nil {
			return udaTraits(uda)
		}
	}
	return TraitsOf(id)
}

// udaTraits: a user-defined aggregate with a COMBINEFUNC runs in two stages
// and does not depend on the order of its rows. One without runs in one
// stage and takes its rows in order, which may matter to its SFUNC: the
// planner keeps the order of its input. A call with an ORDER BY keeps each
// group's rows and sorts them (OrderedDef): its partial states merge, and
// its input order does not matter. Nothing synthesizes its empty result
// from user code. A window evaluates a frame of the whole partition once.
func udaTraits(uda *plan.UdaConfig) AggregateTraits {
	var def plan.UdaDefinition
	if err := def.Unmarshal(uda.Definition); err != nil {
		return unknownAggregateTraits
	}
	single := len(def.Combinefunc) == 0 && len(uda.Order) == 0
	return AggregateTraits{
		EmptyResult:    EmptyResultUnsupported,
		SingleStage:    single,
		OrderSensitive: single,
		WindowMode:     WindowFullPartition,
	}
}

// TraitsOf returns the traits of aggregate id, an aggregate function's
// overload id without the DISTINCT bit. An id without an entry gets traits
// that keep any plan correct.
func TraitsOf(id int64) AggregateTraits {
	if traits, ok := aggregateTraits[id]; ok {
		return traits
	}
	return unknownAggregateTraits
}
