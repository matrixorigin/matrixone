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
	"bufio"
	"container/heap"
	"context"
	"io"
	"math/big"
	"os"
	"slices"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mosort "github.com/matrixorigin/matrixone/pkg/sort"
)

const orderedPercentileConfigVersion byte = 1
const (
	orderedPercentileMaxRunSize = int64(8 << 20)
	orderedPercentileMinRunSize = int64(64 << 10)
	orderedPercentileRunFanIn   = 64
)

// EncodeOrderedPercentileConfig stores the direction and validated percentile
// text in the aggregate extra configuration. The value argument itself stays
// in the executor argument list; only the direct percentile argument is
// removed by compile-time aggregate configuration construction.
func EncodeOrderedPercentileConfig(percentile []byte, descending bool) []byte {
	config := make([]byte, 2+len(percentile))
	config[0] = orderedPercentileConfigVersion
	if descending {
		config[1] = 1
	}
	copy(config[2:], percentile)
	return config
}

func PercentileContReturnType(args []types.Type) types.Type {
	if len(args) == 0 {
		return types.T_float64.ToType()
	}
	if args[0].IsDecimal() {
		scale := args[0].Scale
		if args[0].Width < 38 {
			scale++
		}
		if scale > 38 {
			scale = 38
		}
		return types.New(types.T_decimal128, 38, scale)
	}
	return types.T_float64.ToType()
}

func PercentileDiscReturnType(args []types.Type) types.Type {
	if len(args) == 0 {
		return types.T_float64.ToType()
	}
	return args[0]
}

// PercentileDiscSupportedType reports whether the engine has a SQL ordering
// implementation for a type whose sort path keeps all O(N) scratch in the
// aggregate allocation account. JSON and arrays are deliberately excluded:
// their shared sorter currently builds O(N) Go-heap sidecars that the Group
// account cannot reject or spill. Unlike PERCENTILE_CONT, PERCENTILE_DISC
// returns one of its input values and therefore does not require numeric
// interpolation.
func PercentileDiscSupportedType(typ types.T) bool {
	if typ == types.T_json || typ.IsArray() {
		return false
	}
	return mosort.IsSupportedType(typ)
}

type orderedPercentileMode uint8

const (
	orderedPercentileContinuous orderedPercentileMode = iota
	orderedPercentileDiscrete
)

func decodeOrderedPercentileConfig(b []byte) (*big.Rat, bool, error) {
	descending := false
	if len(b) >= 2 && b[0] == orderedPercentileConfigVersion {
		if b[1] > 1 {
			return nil, false, moerr.NewInvalidInputNoCtx(
				"ordered percentile: invalid sort direction")
		}
		descending = b[1] == 1
		b = b[2:]
	}
	// Keep direct executor tests and old serialized plans readable when the
	// config contains only the percentile text.
	text := string(b)
	if text == "" {
		return nil, false, moerr.NewInvalidInputNoCtx(
			"ordered percentile: percentile is empty")
	}
	p, ok := new(big.Rat).SetString(text)
	if !ok || p.Sign() < 0 || p.Cmp(big.NewRat(1, 1)) > 0 {
		return nil, false, moerr.NewInvalidInputNoCtxf(
			"ordered percentile: percentile must be in [0,1], got %q", text)
	}
	if _, err := strconv.ParseFloat(text, 64); err != nil {
		return nil, false, moerr.NewInvalidInputNoCtxf(
			"ordered percentile: invalid percentile %q", text)
	}
	return p, descending, nil
}

func orderedPercentileRanksWithScratch(
	scratch *percentileArithmeticScratch,
	count uint64,
	p *big.Rat,
	mode orderedPercentileMode,
) (lo, hi uint64, fraction percentileFraction) {
	if mode == orderedPercentileDiscrete {
		lo = scratch.discreteRank(count, p)
		scratch.remainder.SetUint64(0)
		return lo, lo, percentileFraction{
			numerator: &scratch.remainder, denominator: p.Denom(),
		}
	}
	return scratch.ranks(count, p)
}

// percentileDef is PERCENTILE_CONT (orderedPercentileContinuous) or
// PERCENTILE_DISC of args: a SavedArgs aggregate configured with the
// percentile and the order direction.
func percentileDef(args []types.Type, mode orderedPercentileMode) (*AggregateDef, error) {
	if len(args) != 1 {
		return nil, moerr.NewInternalErrorNoCtx("an ordered percentile takes one argument")
	}
	arg := args[0]
	cont := mode == orderedPercentileContinuous
	if cont && arg.IsDecimal() && arg.Width >= 38 {
		return nil, moerr.NewNotSupportedNoCtx("percentile_cont on maximum-width decimal order expressions")
	}
	result := PercentileDiscReturnType(args)
	if cont {
		result = PercentileContReturnType(args)
	}
	// typeswitch:partial the binder casts low-precision floats to float32 and rejects a
	// continuous DECIMAL256; a discrete DECIMAL256 takes percentileDiscDef below
	switch arg.Oid {
	case types.T_bit, types.T_uint64:
		return percentileNumericDef[uint64](arg, result, mode), nil
	case types.T_int8:
		return percentileNumericDef[int8](arg, result, mode), nil
	case types.T_int16:
		return percentileNumericDef[int16](arg, result, mode), nil
	case types.T_int32:
		return percentileNumericDef[int32](arg, result, mode), nil
	case types.T_int64:
		return percentileNumericDef[int64](arg, result, mode), nil
	case types.T_uint8:
		return percentileNumericDef[uint8](arg, result, mode), nil
	case types.T_uint16:
		return percentileNumericDef[uint16](arg, result, mode), nil
	case types.T_uint32:
		return percentileNumericDef[uint32](arg, result, mode), nil
	case types.T_float32:
		return percentileNumericDef[float32](arg, result, mode), nil
	case types.T_float64:
		return percentileNumericDef[float64](arg, result, mode), nil
	case types.T_decimal64:
		asc := types.Decimal64.Compare
		desc := func(a, b types.Decimal64) int { return b.Compare(a) }
		if !cont {
			return percentileOf(arg, result, mode, asc, desc, discreteValue[types.Decimal64]), nil
		}
		scaleDelta := result.Scale - arg.Scale
		return percentileOf(arg, result, mode, asc, desc,
			func(p *orderedPercentile[types.Decimal64], lo, hi types.Decimal64, f percentileFraction) (types.Decimal128, error) {
				return p.arithmetic.interpolateDecimal(FromD64ToD128(lo), FromD64ToD128(hi), f, scaleDelta)
			}), nil
	case types.T_decimal128:
		asc := types.Decimal128.Compare
		desc := func(a, b types.Decimal128) int { return b.Compare(a) }
		if !cont {
			return percentileOf(arg, result, mode, asc, desc, discreteValue[types.Decimal128]), nil
		}
		scaleDelta := result.Scale - arg.Scale
		return percentileOf(arg, result, mode, asc, desc,
			func(p *orderedPercentile[types.Decimal128], lo, hi types.Decimal128, f percentileFraction) (types.Decimal128, error) {
				return p.arithmetic.interpolateDecimal(lo, hi, f, scaleDelta)
			}), nil
	}
	if !cont && PercentileDiscSupportedType(arg.Oid) {
		return percentileDiscDef(arg), nil
	}
	return nil, moerr.NewInternalErrorNoCtx("unsupported type for ordered percentile")
}

func percentileNumericDef[T numeric](arg, result types.Type, mode orderedPercentileMode) *AggregateDef {
	asc, desc := medianNumericComparator[T](), descNumericComparator[T]()
	if mode == orderedPercentileDiscrete {
		return percentileOf(arg, result, mode, asc, desc, discreteValue[T])
	}
	return percentileOf(arg, result, mode, asc, desc,
		func(p *orderedPercentile[T], lo, hi T, f percentileFraction) (float64, error) {
			return interpolateNumericWithScratch(&p.arithmetic, lo, hi, f), nil
		})
}

// descNumericComparator orders T descending; NaN orders as in a descending
// ORDER BY.
func descNumericComparator[T numeric]() func(a, b T) int {
	var zero T
	switch any(zero).(type) {
	case float32:
		return func(a, b T) int {
			return types.Float32OrderDescCompare(any(a).(float32), any(b).(float32))
		}
	case float64:
		return func(a, b T) int {
			return types.Float64OrderDescCompare(any(a).(float64), any(b).(float64))
		}
	}
	asc := medianNumericComparator[T]()
	return func(a, b T) int { return asc(b, a) }
}

func discreteValue[T types.FixedSizeTExceptStrType](_ *orderedPercentile[T], lo, _ T, _ percentileFraction) (T, error) {
	return lo, nil
}

// orderedPercentile is the configuration and scratch of an executor's
// ordered percentile of fixed-width T, and its runs on disk.
type orderedPercentile[T types.FixedSizeTExceptStrType] struct {
	mode       orderedPercentileMode
	percentile *big.Rat
	// compare orders the values: asc, or desc under a DESC order.
	asc, desc, compare func(a, b T) int
	arithmetic         percentileArithmeticScratch
	runs               orderedRuns[T]
}

func (p *orderedPercentile[T]) configure(config []byte) error {
	percentile, descending, err := decodeOrderedPercentileConfig(config)
	if err != nil {
		return err
	}
	p.percentile, p.compare = percentile, p.asc
	if descending {
		p.compare = p.desc
	}
	return nil
}

// percentileOf is an ordered percentile of fixed-width T: value returns the
// result of the values of ranks lo and hi in order.
func percentileOf[T types.FixedSizeTExceptStrType, R any](
	arg, result types.Type, mode orderedPercentileMode, asc, desc func(a, b T) int,
	value func(p *orderedPercentile[T], lo, hi T, f percentileFraction) (R, error),
) *AggregateDef {
	p := &orderedPercentile[T]{mode: mode, asc: asc, desc: desc, compare: asc}
	p.runs.p = p
	p.runs.size = arg.TypeSize()
	name := "percentile_cont"
	if mode == orderedPercentileDiscrete {
		name = "percentile_disc"
	}
	return &AggregateDef{
		Name:      name,
		Args:      []types.Type{arg},
		Result:    result,
		State:     []StateColumn{{Kind: StateSavedArgs, Init: InitNull}},
		Step:      SaveArgs,
		Configure: p.configure,
		Runtime:   &p.runs,
		Props:     AggregateProps{NoDistinct: true},
		Final: func(s *States, chunk int, out *vector.Vector) error {
			if p.percentile == nil {
				return moerr.NewInternalErrorNoCtx("ordered percentile: percentile configuration is not set")
			}
			var vals savedValues[T]
			defer vals.free(s)
			return appendFinal(out, s.Rows(chunk), func(row int) (R, bool, error) {
				var zero R
				if err := context.Cause(s.Context()); err != nil {
					return zero, false, err
				}
				group := chunk*AggBatchSize + row
				var lo, hi T
				var fraction percentileFraction
				if n := p.runs.rows(group); n != 0 {
					// Sync moved the group's every value into its runs.
					l, h, f := orderedPercentileRanksWithScratch(&p.arithmetic, n, p.percentile, p.mode)
					var err error
					if lo, hi, err = p.runs.selectRanks(group, l, h); err != nil {
						return zero, false, err
					}
					fraction = f
				} else {
					n := s.SavedRows(chunk, row)
					if n == 0 {
						return zero, false, nil
					}
					if err := vals.read(s, chunk, row); err != nil {
						return zero, false, err
					}
					l, h, f := orderedPercentileRanksWithScratch(&p.arithmetic, uint64(n), p.percentile, p.mode)
					lo = selectKthSegments(vals.segs, int(l), p.compare, vals.bounds)
					hi = lo
					if h != l {
						hi = selectKthSegments(vals.segs, int(h), p.compare, vals.bounds)
					}
					fraction = f
				}
				v, err := value(p, lo, hi, fraction)
				return v, err == nil, err
			})
		},
	}
}

// ConfigureOrderedPercentileSpill lets a numeric PERCENTILE_CONT or
// PERCENTILE_DISC executor that is final (no partial result is taken from
// it) write its values in sorted runs to files createFile makes, when they
// take limit bytes, and report what it wrote. Other executors ignore it.
func ConfigureOrderedPercentileSpill(
	agg AggFuncExec,
	limit int64,
	ctx context.Context,
	createFile func() (*os.File, error),
	report func(int64, int64, int64),
) {
	exec, ok := agg.(*groupAggExec)
	if !ok {
		return
	}
	spill, ok := exec.def.Runtime.(orderedRunsConfig)
	if !ok {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	spill.configureRuns(min(max(limit, orderedPercentileMinRunSize), orderedPercentileMaxRunSize),
		ctx, createFile, report)
}

type orderedRunsConfig interface {
	configureRuns(limit int64, ctx context.Context, createFile func() (*os.File, error), report func(int64, int64, int64))
}

// orderedPercentileRun is a sorted run of a group's values on disk.
type orderedPercentileRun struct {
	start int64
	end   int64
	pos   int64
	rows  uint64
	level uint8
}

// orderedRuns is the AggSpiller of an ordered percentile: when the saved
// values take the limit, it writes each group's values sorted, as a run, and
// clears them; runs of a group are merged by level, at most
// orderedPercentileRunFanIn of them. Final reads a group's ranks from its
// runs.
type orderedRuns[T types.FixedSizeTExceptStrType] struct {
	p *orderedPercentile[T]
	// size is the byte size of a value.
	size       int
	limit      int64
	ctx        context.Context
	createFile func() (*os.File, error)
	report     func(bytes, rows, retained int64)
	data       *os.File
	// groups[g] are group g's runs.
	groups [][]orderedPercentileRun
	buf    []byte
}

func (r *orderedRuns[T]) configureRuns(
	limit int64, ctx context.Context, createFile func() (*os.File, error), report func(int64, int64, int64),
) {
	r.limit, r.ctx, r.createFile, r.report = limit, ctx, createFile, report
}

func (r *orderedRuns[T]) context() context.Context {
	if r.ctx == nil {
		return context.Background()
	}
	return r.ctx
}

func (r *orderedRuns[T]) SetAllocationAccount(*AllocationAccount) error { return nil }
func (r *orderedRuns[T]) ClearAllocationAccount()                       {}

// Sync moves, before Flush, the values of a state that spilled into runs too,
// so each group is either all in memory or all on disk.
func (r *orderedRuns[T]) Sync(s *States) error {
	if !r.Spilled() {
		return nil
	}
	if err := r.drain(s); err != nil {
		return err
	}
	for group := range r.groups {
		if err := r.compact(group); err != nil {
			return err
		}
	}
	return nil
}

func (r *orderedRuns[T]) Grown(s *States) error {
	if r.createFile == nil || r.limit <= 0 || s.savedBytes() < r.limit {
		return nil
	}
	return r.drain(s)
}

func (r *orderedRuns[T]) Spilled() bool {
	for _, runs := range r.groups {
		if len(runs) != 0 {
			return true
		}
	}
	return false
}

func (r *orderedRuns[T]) Size() int64 {
	var size int64
	for _, runs := range r.groups {
		size += int64(cap(runs)) * 40
	}
	return size
}

func (r *orderedRuns[T]) Free() {
	if r.data != nil {
		_ = r.data.Close()
	}
	r.data, r.groups = nil, nil
}

// rows is the number of values in group's runs.
func (r *orderedRuns[T]) rows(group int) uint64 {
	if group >= len(r.groups) {
		return 0
	}
	var n uint64
	for _, run := range r.groups[group] {
		n += run.rows
	}
	return n
}

// drain writes the saved values of every group as a run, then clears them.
// If a run fails, the runs are as they were and the values stay saved; once
// every run is written the values are on disk, and a failure to clear them
// keeps the runs.
func (r *orderedRuns[T]) drain(s *States) (retErr error) {
	ctx := r.context()
	before := make([][]orderedPercentileRun, len(r.groups))
	for i, runs := range r.groups {
		before[i] = slices.Clone(runs)
	}
	written := false
	defer func() {
		if retErr != nil && !written {
			r.groups = before
		}
	}()
	var vals savedValues[T]
	defer vals.free(s)
	for chunk := range s.Chunks() {
		for row := range s.Rows(chunk) {
			n := s.SavedRows(chunk, row)
			if n == 0 {
				continue
			}
			if err := context.Cause(ctx); err != nil {
				return err
			}
			if err := vals.read(s, chunk, row); err != nil {
				return err
			}
			values, err := vals.flat(s, n)
			if err != nil {
				return err
			}
			slices.SortFunc(values, r.p.compare)
			if err = r.write(s, chunk*AggBatchSize+row, values); err != nil {
				return err
			}
		}
	}
	written = true
	return s.clearSaved()
}

// write writes values, sorted, as a run of group.
func (r *orderedRuns[T]) write(s *States, group int, values []T) error {
	if r.data == nil {
		data, err := r.createFile()
		if err != nil {
			return err
		}
		r.data = data
	}
	start, err := r.data.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(r.data, 64*1024)
	for i := range values {
		if i&1023 == 0 {
			if err = context.Cause(r.context()); err != nil {
				return err
			}
		}
		if _, err = w.Write(types.EncodeFixed(values[i])); err != nil {
			return err
		}
	}
	if err = w.Flush(); err != nil {
		return err
	}
	end, err := r.data.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	for len(r.groups) <= group {
		r.groups = append(r.groups, nil)
	}
	r.groups[group] = append(r.groups[group], orderedPercentileRun{
		start: start, end: end, pos: start, rows: uint64(len(values)),
	})
	if r.report != nil {
		r.report(end-start, int64(len(values)), s.ae.Size()+r.Size())
	}
	return r.compact(group)
}

// compact merges group's runs until it has at most
// orderedPercentileRunFanIn: the first fan-in of a level, else the first
// fan-in runs.
func (r *orderedRuns[T]) compact(group int) error {
	for len(r.groups[group]) > orderedPercentileRunFanIn {
		runs := r.groups[group]
		level, ok := firstCompactableRunLevel(runs)
		var source, rest []orderedPercentileRun
		next := runs[0].level
		if ok {
			for _, run := range runs {
				if run.level == level && len(source) < orderedPercentileRunFanIn {
					source = append(source, run)
				} else {
					rest = append(rest, run)
				}
			}
			next = level
			if next < 255 {
				next++
			}
		} else {
			source = slices.Clone(runs[:orderedPercentileRunFanIn])
			rest = slices.Clone(runs[orderedPercentileRunFanIn:])
		}
		merged, err := r.merge(source, next)
		if err != nil {
			return err
		}
		r.groups[group] = append(rest, merged)
	}
	return nil
}

func firstCompactableRunLevel(runs []orderedPercentileRun) (uint8, bool) {
	for level := uint16(0); level <= 255; level++ {
		count := 0
		for _, run := range runs {
			if uint16(run.level) == level {
				count++
				if count >= orderedPercentileRunFanIn {
					return uint8(level), true
				}
			}
		}
	}
	return 0, false
}

// merge writes the runs of source as one run of level.
func (r *orderedRuns[T]) merge(source []orderedPercentileRun, level uint8) (orderedPercentileRun, error) {
	var merged orderedPercentileRun
	h, err := r.open(source)
	if err != nil {
		return merged, err
	}
	start, err := r.data.Seek(0, io.SeekEnd)
	if err != nil {
		return merged, err
	}
	w := bufio.NewWriterSize(r.data, 64*1024)
	var rows uint64
	for h.Len() > 0 {
		if rows&1023 == 0 {
			if err = context.Cause(r.context()); err != nil {
				return merged, err
			}
		}
		value, err := h.next(r)
		if err != nil {
			return merged, err
		}
		if _, err = w.Write(types.EncodeFixed(value)); err != nil {
			return merged, err
		}
		rows++
	}
	if err = w.Flush(); err != nil {
		return merged, err
	}
	end, err := r.data.Seek(0, io.SeekCurrent)
	if err != nil {
		return merged, err
	}
	return orderedPercentileRun{start: start, end: end, pos: start, rows: rows, level: level}, nil
}

// selectRanks returns the values of ranks lo and hi of group's runs.
func (r *orderedRuns[T]) selectRanks(group int, lo, hi uint64) (T, T, error) {
	var loValue, zero T
	h, err := r.open(r.groups[group])
	if err != nil {
		return zero, zero, err
	}
	for rank := uint64(0); h.Len() > 0; rank++ {
		if rank&1023 == 0 {
			if err = context.Cause(r.context()); err != nil {
				return zero, zero, err
			}
		}
		value, err := h.next(r)
		if err != nil {
			return zero, zero, err
		}
		if rank == lo {
			loValue = value
		}
		if rank == hi {
			return loValue, value, nil
		}
	}
	return zero, zero, moerr.NewInternalErrorNoCtx("ordered percentile: spilled run ended before requested rank")
}

// open returns a heap over the heads of runs, read from their starts.
func (r *orderedRuns[T]) open(source []orderedPercentileRun) (*runHeap[T], error) {
	if r.data == nil {
		return nil, moerr.NewInternalErrorNoCtx("ordered percentile: missing spill data")
	}
	h := &runHeap[T]{
		runs:    slices.Clone(source),
		heads:   make([]T, len(source)),
		live:    make([]int, 0, len(source)),
		compare: r.p.compare,
	}
	for i := range h.runs {
		h.runs[i].pos = h.runs[i].start
		value, ok, err := r.read(&h.runs[i])
		if err != nil {
			return nil, err
		}
		if ok {
			h.heads[i] = value
			h.live = append(h.live, i)
		}
	}
	heap.Init(h)
	return h, nil
}

// read reads the next value of run.
func (r *orderedRuns[T]) read(run *orderedPercentileRun) (T, bool, error) {
	var zero T
	if run.pos >= run.end {
		return zero, false, nil
	}
	if len(r.buf) < r.size {
		r.buf = make([]byte, r.size)
	}
	if _, err := r.data.ReadAt(r.buf[:r.size], run.pos); err != nil {
		return zero, false, err
	}
	run.pos += int64(r.size)
	return types.DecodeFixed[T](r.buf[:r.size]), true, nil
}

// runHeap orders runs by their heads; equal heads by run.
type runHeap[T types.FixedSizeTExceptStrType] struct {
	runs    []orderedPercentileRun
	heads   []T
	live    []int
	compare func(a, b T) int
}

func (h *runHeap[T]) Len() int { return len(h.live) }
func (h *runHeap[T]) Less(i, j int) bool {
	l, r := h.live[i], h.live[j]
	if c := h.compare(h.heads[l], h.heads[r]); c != 0 {
		return c < 0
	}
	return l < r
}
func (h *runHeap[T]) Swap(i, j int) { h.live[i], h.live[j] = h.live[j], h.live[i] }
func (h *runHeap[T]) Push(x any)    { h.live = append(h.live, x.(int)) }
func (h *runHeap[T]) Pop() any {
	last := h.live[len(h.live)-1]
	h.live = h.live[:len(h.live)-1]
	return last
}

// next returns the least head and reads its run's next value.
func (h *runHeap[T]) next(r *orderedRuns[T]) (T, error) {
	run := h.live[0]
	value := h.heads[run]
	next, ok, err := r.read(&h.runs[run])
	if err != nil {
		return value, err
	}
	if ok {
		h.heads[run] = next
		heap.Fix(h, 0)
	} else {
		heap.Pop(h)
	}
	return value, nil
}

// percentileDiscDef is PERCENTILE_DISC of a type its numeric forms do not
// take: strings, dates and the rest SQL orders (PercentileDiscSupportedType).
// Final sorts each group's values as ORDER BY would.
func percentileDiscDef(arg types.Type) *AggregateDef {
	var percentile *big.Rat
	var descending bool
	var arithmetic percentileArithmeticScratch
	return &AggregateDef{
		Name:   "percentile_disc",
		Args:   []types.Type{arg},
		Result: arg,
		State:  []StateColumn{{Kind: StateSavedArgs, Init: InitNull}},
		Step:   SaveArgs,
		Configure: func(config []byte) (err error) {
			percentile, descending, err = decodeOrderedPercentileConfig(config)
			return err
		},
		Props: AggregateProps{NoDistinct: true},
		Final: func(s *States, chunk int, out *vector.Vector) error {
			if percentile == nil {
				return moerr.NewInternalErrorNoCtx("ordered percentile: percentile configuration is not set")
			}
			mp := out.MPool()
			values, err := s.ae.allocation.newVector(arg, mp)
			if err != nil {
				return err
			}
			defer values.Free(mp)
			var selectors []int64
			defer func() {
				if selectors != nil {
					mpool.FreeSlice(s.ae.mp, selectors)
				}
			}()
			// put sets the next value: varlen values append, fixed-width
			// ones go in place, after the length is set.
			next := 0
			put := func(arg []byte) error {
				next++
				return values.SetRawBytesAt(next-1, arg, mp)
			}
			if arg.IsVarlen() {
				put = func(arg []byte) error {
					next++
					return vector.AppendBytes(values, arg, false, mp)
				}
			}
			ctx := s.Context()
			for row := range s.Rows(chunk) {
				if err = context.Cause(ctx); err != nil {
					return err
				}
				n := s.SavedRows(chunk, row)
				if n == 0 {
					if err = vector.AppendNull(out, mp); err != nil {
						return err
					}
					continue
				}
				values.CleanOnlyData()
				if err = values.PreExtend(n, mp); err != nil {
					return err
				}
				if !arg.IsVarlen() {
					values.SetLength(n)
				}
				next = 0
				if err = s.EachSaved(chunk, row, func(arg []byte) error {
					if next == n {
						return moerr.NewInternalErrorNoCtx("aggregate saved argument count mismatch")
					}
					if next&1023 == 0 {
						if err := context.Cause(ctx); err != nil {
							return err
						}
					}
					return put(arg)
				}); err != nil {
					return err
				}
				if next != n {
					return moerr.NewInternalErrorNoCtx("aggregate saved argument count mismatch")
				}
				if err = grow(s, &selectors, n); err != nil {
					return err
				}
				for i := range selectors {
					selectors[i] = int64(i)
				}
				mosort.SortByVectors(selectors, []*vector.Vector{values}, []bool{descending}, []bool{false})
				rank := arithmetic.discreteRank(uint64(n), percentile)
				if err = out.UnionOne(values, selectors[rank], mp); err != nil {
					return err
				}
			}
			return nil
		},
	}
}
