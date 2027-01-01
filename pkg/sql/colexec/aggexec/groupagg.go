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
	"context"
	"hash/maphash"
	"io"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// groupAggExec runs any AggregateDef. Storage, the intermediate and spill
// codecs, allocation accounting and the generic preflight come from aggExec;
// the definition supplies Step, Combine and Final.
type groupAggExec struct {
	aggExec
	def    *AggregateDef
	states States
	// object is the definition's Object state column, or nil.
	object *ObjectSpec
	// one and bulk are reused group vectors for the row and whole-vector
	// forms of fill and merge.
	one  [1]uint64
	bulk []uint64
	// seed is the statistics partial result given by SeedStatistics,
	// combined into every group at each Flush until Free.
	seed *groupAggExec
	// varlena lists the varlena state columns. compactAt[chunk][col] is the
	// area size of a varlena column at which to look for stale bytes.
	varlena   []int
	compactAt []compactThresholds
	// live is the sliding window kernels' count of the rows in the frame.
	live int64
	// distinctContributions[chunk][row] are the counts a COUNT(DISTINCT)
	// spill added to a group (distinct_spill.go).
	distinctContributions []*vector.Vector
	// configured says def.Configure took a configuration, whose hash is
	// configHash: merged states must have the same.
	configured bool
	configHash uint64
	// saved: the definition's state is a SavedArgs column.
	saved bool
	// spiller is the definition's runtime when it is an AggSpiller.
	spiller AggSpiller
}

// configSeed hashes the configurations of the executors of this process.
var configSeed = maphash.MakeSeed()

// sync folds the rows the definition's runtime buffers into their groups.
func (exec *groupAggExec) sync() error {
	if exec.def.Runtime == nil {
		return nil
	}
	return exec.def.Runtime.Sync(&exec.states)
}

// syncPartial is sync before the state is read as a partial result: to save
// it, or as a merge source. A state with values on disk cannot be one.
func (exec *groupAggExec) syncPartial() error {
	if exec.spiller != nil && exec.spiller.Spilled() {
		return moerr.NewInternalErrorNoCtxf(
			"%s spilled to disk cannot be a partial result", exec.def.Name)
	}
	return exec.sync()
}

// grown lets the definition's spiller move saved arguments to disk after a
// batch.
func (exec *groupAggExec) grown() error {
	if exec.spiller == nil {
		return nil
	}
	return exec.spiller.Grown(&exec.states)
}

// UnmarshalFromReader replaces the state, and so drops the spiller's runs
// once the new state is in.
func (exec *groupAggExec) UnmarshalFromReader(reader io.Reader, mp *mpool.MPool) error {
	if err := exec.aggExec.UnmarshalFromReader(reader, mp); err != nil {
		return err
	}
	if exec.spiller != nil {
		exec.spiller.Free()
	}
	return nil
}

// AdditionalMemorySize is what the spiller holds outside the pool.
func (exec *groupAggExec) AdditionalMemorySize() int64 {
	if exec.spiller == nil {
		return 0
	}
	return exec.spiller.Size()
}

func (exec *groupAggExec) SetAllocationAccount(allocation *AllocationAccount) error {
	if err := exec.aggExec.SetAllocationAccount(allocation); err != nil {
		return err
	}
	if exec.def.Runtime != nil {
		return exec.def.Runtime.SetAllocationAccount(allocation)
	}
	return nil
}

func (exec *groupAggExec) ClearAllocationAccount(allocation *AllocationAccount) error {
	if err := exec.aggExec.ClearAllocationAccount(allocation); err != nil {
		return err
	}
	if exec.def.Runtime != nil {
		exec.def.Runtime.ClearAllocationAccount()
	}
	return nil
}

func (exec *groupAggExec) SaveIntermediateResult(cnt int64, flags [][]uint8, writer io.Writer) error {
	if err := exec.syncPartial(); err != nil {
		return err
	}
	return exec.aggExec.SaveIntermediateResult(cnt, flags, writer)
}

func (exec *groupAggExec) PartialColumns(chunk int, vecs []*vector.Vector, mp *mpool.MPool) error {
	if err := exec.syncPartial(); err != nil {
		return err
	}
	return exec.aggExec.PartialColumns(chunk, vecs, mp)
}

func (exec *groupAggExec) LoadPartial(vecs []*vector.Vector, mp *mpool.MPool) error {
	if err := exec.aggExec.LoadPartial(vecs, mp); err != nil {
		return err
	}
	if exec.spiller != nil {
		exec.spiller.Free()
	}
	return nil
}

func (exec *groupAggExec) SaveSpillIntermediateRows(chunk int, rows []int64, writer io.Writer) error {
	if err := exec.syncPartial(); err != nil {
		return err
	}
	return exec.aggExec.SaveSpillIntermediateRows(chunk, rows, writer)
}

// Configure gives the definition its configuration.
func (exec *groupAggExec) Configure(config []byte) error {
	if exec.def.Configure == nil {
		return exec.aggExec.Configure(config)
	}
	if err := exec.def.Configure(config); err != nil {
		return err
	}
	// The configuration may settle the result type, and how the column
	// keeps distinct entries.
	exec.retType = exec.def.Result
	exec.setEncodeDistinct()
	exec.configured, exec.configHash = true, maphash.Bytes(configSeed, config)
	return nil
}

type compactThresholds [len(vectorAreaChunkCapacity{}.bytes)]int

// varlenaCompactionSlack is how far a varlena state column's area may exceed
// its live bytes before the executor compacts it.
const varlenaCompactionSlack = 1 << 20

// newGroupAggExec builds the executor of def. A DISTINCT executor saves each
// group's distinct arguments, and at Flush runs Step over them (aggExec's
// saved arguments: the arena skiplist and the fixed-width index).
func newGroupAggExec(mp *mpool.MPool, id int64, def *AggregateDef, distinct bool) (*groupAggExec, error) {
	saved := def != nil && len(def.State) != 0 && def.State[0].Kind == StateSavedArgs
	if def == nil || def.Step == nil || len(def.State) == 0 ||
		(saved && (def.Combine != nil || len(def.State) != 1 || def.Final == nil)) ||
		(def.Props.StatsSeed != nil && def.Combine == nil) ||
		((def.Props.VarlenaGrowth == GrowthReserved) !=
			(def.ReserveFill != nil && def.ReserveMerge != nil)) {
		return nil, moerr.NewInternalErrorNoCtxf("aggregate %d has an incomplete definition", id)
	}
	if def.Final == nil && !def.State[0].Type.Eq(def.Result) {
		return nil, moerr.NewInternalErrorNoCtxf(
			"aggregate %d needs a Final: its state is not its result", id)
	}
	distinct = distinct && !def.Props.DistinctInsensitive
	if distinct && def.Props.NoDistinct {
		return nil, moerr.NewNotSupportedNoCtxf("%s in distinct mode", def.Name)
	}
	if distinct && !def.Props.CountsDistinct && !saved && len(def.Args) != 1 {
		return nil, moerr.NewNotSupportedNoCtxf(
			"DISTINCT aggregate %d of %d arguments", id, len(def.Args))
	}
	stateTypes := make([]types.Type, 0, len(def.State))
	var varlena []int
	var object *ObjectSpec
	for i, col := range def.State {
		if saved {
			break
		}
		if col.Init != def.State[0].Init {
			return nil, moerr.NewNotSupportedNoCtxf(
				"aggregate %d: state columns with different initial values", id)
		}
		if col.Kind == StateObject {
			if col.Object == nil || col.Object.New == nil || i != len(def.State)-1 {
				return nil, moerr.NewInternalErrorNoCtxf(
					"aggregate %d: an Object state column must be the last, with a New", id)
			}
			object = col.Object
			continue
		}
		if col.Type.IsVarlen() {
			// The preflight reserves the first MaxVarlenaStateColumns of a chunk.
			bounded := def.Props.VarlenaGrowth == GrowthReserved ||
				(def.Props.VarlenaGrowth == GrowthArgBytes && i < len(def.Args) && def.Args[i].Eq(col.Type))
			if !bounded || i >= MaxVarlenaStateColumns {
				return nil, moerr.NewNotSupportedNoCtxf(
					"aggregate %d: varlena state column %d without a growth bound", id, i)
			}
			varlena = append(varlena, i)
		}
		stateTypes = append(stateTypes, col.Type)
	}
	if object != nil && distinct {
		// Under DISTINCT the executor keeps arguments, not objects.
		return nil, moerr.NewNotSupportedNoCtxf("%s in distinct mode", def.Name)
	}
	exec := &groupAggExec{def: def, object: object, saved: saved}
	opaque := false
	if saved && def.State[0].Encode != nil {
		// The column keeps every row's entry; Final takes DISTINCT.
		exec.states.encode, exec.states.distinct = def.State[0].Encode, distinct
		distinct, opaque = false, true
	}
	if b, ok := def.Runtime.(interface{ bindStates(*States) }); ok {
		b.bindStates(&exec.states)
	}
	exec.spiller, _ = def.Runtime.(AggSpiller)
	exec.mp = mp
	exec.aggInfo = aggInfo{
		aggId:      id,
		isDistinct: distinct,
		argTypes:   def.Args,
		retType:    def.Result,
		stateTypes: stateTypes,
		emptyNull:  def.State[0].Init == InitNull,
		saveArg:    distinct || saved,
		opaqueArg:  opaque,
	}
	if object != nil && !distinct {
		exec.aggInfo.makeObject = func(mp *mpool.MPool, allocation *AllocationAccount) (AggObject, error) {
			return object.New(mp, allocation)
		}
	}
	if !distinct {
		// A DISTINCT executor keeps arguments, not state columns.
		exec.varlena = varlena
		exec.states.varlena = varlena
		exec.narrowState = def.Props.NarrowState
		exec.mayHoldNarrow = def.Props.NarrowState
	}
	exec.states.ae = &exec.aggExec
	exec.setEncodeDistinct()
	return exec, nil
}

// setSingleGroupExecution: the executor has one group, so a SavedArgs
// aggregate of one fixed-width argument keeps it dense (denseArgs).
func (exec *groupAggExec) setSingleGroupExecution() error {
	if len(exec.state) != 0 || len(exec.standby) != 0 {
		return mpool.ErrAllocationAccountInvariant
	}
	if exec.saved && !exec.isDistinct && exec.states.encode == nil && len(exec.argTypes) == 1 &&
		!exec.argTypes[0].IsVarlen() && exec.argTypes[0].TypeSize() <= denseMaxValue {
		exec.denseArgs = true
	}
	return nil
}

// IsDistinct reports the query's DISTINCT, also for a SavedArgs column with
// an Encode, which keeps every row and leaves DISTINCT to Final.
func (exec *groupAggExec) IsDistinct() bool {
	return exec.isDistinct || exec.states.distinct
}

func (exec *groupAggExec) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	exec.one[0] = uint64(groupIndex + 1)
	if exec.preflightsOwnFill() {
		// The row's preflight undoes what it made if it fails, so a failed
		// Fill leaves the state as it was.
		if err := exec.PreflightBatchFill(row, exec.one[:], vectors); err != nil {
			return err
		}
	}
	return exec.BatchFill(row, exec.one[:], vectors)
}

// preflightsOwnFill: Fill and BulkFill, which callers run without a
// preflight, run one first, as an Object column's growth is reserved there.
func (exec *groupAggExec) preflightsOwnFill() bool {
	return exec.object != nil && exec.allocation != nil && !exec.IsDistinct()
}

func (exec *groupAggExec) step(offset int, groups []uint64, vectors []*vector.Vector) error {
	err := exec.def.Step(&exec.states, offset, groups, vectors)
	exec.compactGroups(groups)
	return err
}

func (exec *groupAggExec) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	if exec.IsDistinct() && !exec.saved {
		return exec.bulkFillDistinctArgs(groupIndex, vectors)
	}
	n := 0
	if len(vectors) > 0 {
		n = vectors[0].Length()
	}
	if exec.preflightsOwnFill() {
		groups := exec.bulk[:0]
		for start := 0; start < n; start += hashmap.UnitLimit {
			end := min(start+hashmap.UnitLimit, n)
			groups = slices.Grow(groups[:0], end-start)[:end-start]
			for i := range groups {
				groups[i] = uint64(groupIndex + 1)
			}
			if err := exec.PreflightBatchFill(start, groups, vectors); err != nil {
				return err
			}
			if err := exec.step(start, groups, vectors); err != nil {
				return err
			}
		}
		exec.bulk = groups
		return nil
	}
	if err := exec.stepGroup(uint64(groupIndex), 0, n, vectors); err != nil {
		return err
	}
	return exec.grown()
}

// BulkFillRange is BulkFill for rows offset to offset+n-1. An aggregate without
// a kernel for one group needs scratch for n rows, which the next call reuses.
func BulkFillRange(exec AggFuncExec, groupIndex, offset, n int, vectors []*vector.Vector) error {
	if agg, ok := exec.(*groupAggExec); ok && !agg.IsDistinct() && !agg.preflightsOwnFill() {
		if err := agg.stepGroup(uint64(groupIndex), offset, n, vectors); err != nil {
			return err
		}
		return agg.grown()
	}
	for row := offset; row < offset+n; row++ {
		if err := exec.Fill(groupIndex, row, vectors); err != nil {
			return err
		}
	}
	return nil
}

// stepGroup folds rows offset to offset+n-1 into the zero-based group.
func (exec *groupAggExec) stepGroup(group uint64, offset, n int, vectors []*vector.Vector) error {
	if exec.def.Kernels.StepGroup != nil {
		err := exec.def.Kernels.StepGroup(&exec.states, group, offset, n, vectors)
		exec.one[0] = group + 1
		exec.compactGroups(exec.one[:])
		return err
	}
	exec.bulk = slices.Grow(exec.bulk[:0], n)[:n]
	for i := range exec.bulk {
		exec.bulk[i] = group + 1
	}
	return exec.step(offset, exec.bulk, vectors)
}

func (exec *groupAggExec) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if exec.IsDistinct() && !exec.saved {
		return exec.batchFillArgs(offset, groups, vectors, true)
	}
	// step, by hand: the group operator calls this once per 256 rows or
	// fewer, so a call frame shows.
	err := exec.def.Step(&exec.states, offset, groups, vectors)
	exec.compactGroups(groups)
	if err == nil && exec.spiller != nil {
		err = exec.grown()
	}
	return err
}

// BatchFillCounted implements RowCountFiller.
func (exec *groupAggExec) BatchFillCounted(offset int, groups []uint64, vectors []*vector.Vector, counts *[RowCountSlots]int64) error {
	if !exec.takesRowCounts() {
		return exec.BatchFill(offset, groups, vectors)
	}
	return exec.def.Kernels.StepCounted(&exec.states, offset, groups, vectors, counts)
}

func (exec *groupAggExec) takesRowCounts() bool {
	return !exec.IsDistinct() && exec.def.Kernels.StepCounted != nil
}

// PrefersInt64Input implements Int64DecimalFiller.
func (exec *groupAggExec) PrefersInt64Input() bool {
	k := &exec.def.Kernels
	return !exec.IsDistinct() && k.StepInt64 != nil && k.PrefersInt64(&exec.states)
}

// BatchFillInt64 implements Int64DecimalFiller.
func (exec *groupAggExec) BatchFillInt64(offset int, groups []uint64, vals []int64, counts *[RowCountSlots]int64) error {
	if exec.IsDistinct() {
		return errInt64InputDistinct()
	}
	if exec.def.Kernels.StepInt64 == nil {
		return moerr.NewInternalErrorNoCtxf("aggregate %d given int64 input", exec.aggId)
	}
	return exec.def.Kernels.StepInt64(&exec.states, offset, groups, vals, counts)
}

func (exec *groupAggExec) windowSlidingSupported() bool {
	return !exec.IsDistinct() && exec.def.Kernels.SlidingAdd != nil &&
		exec.def.Kernels.SlidingRemove != nil
}

func (exec *groupAggExec) addWindowRow(row int, vectors []*vector.Vector) error {
	return exec.def.Kernels.SlidingAdd(&exec.states, row, vectors, &exec.live)
}

func (exec *groupAggExec) removeWindowRow(row int, vectors []*vector.Vector) error {
	return exec.def.Kernels.SlidingRemove(&exec.states, row, vectors, &exec.live)
}

// mergeSource returns next as a source of exec's merge, with its buffered
// rows in its groups.
func (exec *groupAggExec) mergeSource(next AggFuncExec) (*groupAggExec, error) {
	other, ok := next.(*groupAggExec)
	if !ok || other.aggId != exec.aggId || other.IsDistinct() != exec.IsDistinct() ||
		!slices.EqualFunc(other.stateTypes, exec.stateTypes, types.Type.Eq) ||
		!slices.EqualFunc(other.argTypes, exec.argTypes, types.Type.Eq) ||
		!other.retType.Eq(exec.retType) {
		return nil, moerr.NewInternalErrorNoCtx("cannot merge incompatible aggregate states")
	}
	if exec.configured && other.configured && exec.configHash != other.configHash {
		return nil, moerr.NewInvalidInputNoCtx("cannot merge aggregate states of different configurations")
	}
	if err := other.syncPartial(); err != nil {
		return nil, err
	}
	return other, nil
}

func (exec *groupAggExec) BatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	other, err := exec.mergeSource(next)
	if err != nil {
		return err
	}
	if exec.saveArg {
		if err = exec.batchMergeArgs(&other.aggExec, offset, groups, exec.isDistinct); err != nil {
			return err
		}
		return exec.grown()
	}
	if exec.def.Combine == nil {
		return exec.cannotMerge()
	}
	err = exec.def.Combine(&exec.states, groups, &other.states, offset)
	exec.compactGroups(groups)
	return err
}

// MergeError is nil when partial states of agg merge, and otherwise the
// error merging them fails with: an aggregate whose definition has no
// Combine runs in one stage, and its operator must not spill it.
func MergeError(agg AggFuncExec) error {
	if exec, ok := agg.(*groupAggExec); ok && !exec.saveArg && exec.def.Combine == nil {
		return exec.cannotMerge()
	}
	return nil
}

// ReservesFromState reports whether agg reserves a Step's growth from its
// groups' current states (GrowthReserved): each reservation must be followed
// by its Step before the next one, so a caller cannot reserve several
// batches ahead.
func ReservesFromState(agg AggFuncExec) bool {
	exec, ok := agg.(*groupAggExec)
	return ok && exec.def.Props.VarlenaGrowth == GrowthReserved
}

func (exec *groupAggExec) cannotMerge() error {
	return moerr.NewNotSupportedNoCtxf("merging partial states of %s, which has no combine function", exec.def.Name)
}

// compactGroups compacts the varlena state of the chunks groups touch when
// replaced values have left more stale bytes than live ones. It inlines to
// a length test when the state is fixed width.
func (exec *groupAggExec) compactGroups(groups []uint64) {
	if len(exec.varlena) != 0 {
		exec.compactTouched(groups)
	}
}

func (exec *groupAggExec) compactTouched(groups []uint64) {
	last := -1
	for _, g := range groups {
		if g == GroupNotMatched {
			continue
		}
		if x, _ := exec.getXY(g - 1); x != last && x < len(exec.state) {
			last = x
			exec.compactChunk(x)
		}
	}
}

// compactChunk compacts a varlena column once its stale bytes exceed its
// live bytes by varlenaCompactionSlack. It counts the live bytes only when the
// area passes 2*live+slack, the least size at which that can be true, so a
// scan follows at least slack bytes of growth. Compaction only bounds stale
// bytes: if it cannot allocate, the state stays as it is.
func (exec *groupAggExec) compactChunk(chunk int) {
	for len(exec.compactAt) <= chunk {
		var at compactThresholds
		for i := range at {
			at[i] = varlenaCompactionSlack
		}
		exec.compactAt = append(exec.compactAt, at)
	}
	at := &exec.compactAt[chunk]
	for _, col := range exec.varlena {
		vec := exec.state[chunk].vecs[col]
		if len(vec.GetArea()) <= at[col] {
			continue
		}
		live := 0
		for row := 0; row < vec.Length(); row++ {
			if vec.IsNull(uint64(row)) {
				continue
			}
			if value := vec.GetRawBytesAt(row); len(value) > types.VarlenaInlineSize {
				live += len(value)
			}
		}
		if len(vec.GetArea())-live > live+varlenaCompactionSlack {
			if compact, err := exec.compactVarlena(&exec.state[chunk], vec); err == nil {
				vec.Free(exec.mp)
				*vec = *compact
			}
		}
		at[col] = 2*live + varlenaCompactionSlack
	}
}

// compactVarlena returns a copy of vec, a varlena state column of st, that
// holds only its live bytes. The copy keeps the chunk's capacity and, for
// NULL-initialized state, the NULL marks of the rows past its length:
// GroupGrow publishes those rows without initializing them again.
func (exec *groupAggExec) compactVarlena(st *aggState, vec *vector.Vector) (*vector.Vector, error) {
	compact, err := vec.CloneToFlatCompact(exec.mp)
	if err != nil {
		return nil, err
	}
	length, capacity := vec.Length(), int(st.capacity)
	if err = compact.PreExtend(capacity-length, exec.mp); err == nil && exec.emptyNull {
		if err = compact.PreExtendNulls(capacity, exec.mp); err == nil {
			compact.GetNulls().AddRange(uint64(length), uint64(capacity))
		}
	}
	if err != nil {
		compact.Free(exec.mp)
		return nil, err
	}
	return compact, nil
}

// SeedStatistics takes a statistics partial result. The last one given is
// the one each Flush applies.
func (exec *groupAggExec) SeedStatistics(value any) error {
	if exec.def.Props.StatsSeed == nil {
		return nil
	}
	if exec.IsDistinct() {
		return moerr.NewInternalErrorNoCtxf(
			"statistics partial result for DISTINCT aggregate %d", exec.aggId)
	}
	seed, err := newGroupAggExec(exec.mp, exec.aggId, exec.def, false)
	if err != nil {
		return err
	}
	if err = GrowWindowGroups(seed, 1); err == nil {
		err = exec.def.Props.StatsSeed(&seed.states, value)
	}
	if err != nil {
		seed.Free()
		return err
	}
	exec.freeSeed()
	exec.seed = seed
	return nil
}

func (exec *groupAggExec) freeSeed() {
	if exec.seed != nil {
		exec.seed.Free()
		exec.seed = nil
	}
}

// applySeed combines the statistics partial result into every group.
func (exec *groupAggExec) applySeed() error {
	if exec.seed == nil {
		return nil
	}
	for g := range exec.GetNumGroups() {
		exec.one[0] = uint64(g + 1)
		if err := exec.def.Combine(&exec.states, exec.one[:], &exec.seed.states, 0); err != nil {
			return err
		}
	}
	return nil
}

// Flush returns one result vector per state chunk and leaves the executor
// empty.
// FlushWithContext is Flush; a Final checks ctx (States.Context).
func (exec *groupAggExec) FlushWithContext(ctx context.Context) ([]*vector.Vector, error) {
	exec.states.ctx = ctx
	defer func() { exec.states.ctx = nil }()
	return exec.Flush()
}

func (exec *groupAggExec) Flush() (_ []*vector.Vector, retErr error) {
	if exec.IsDistinct() && !exec.saved {
		return exec.flushDistinct()
	}
	exec.freePendingObjects()
	if err := exec.sync(); err != nil {
		return nil, err
	}
	if err := exec.widenIfNarrow(); err != nil {
		return nil, err
	}
	if err := exec.applySeed(); err != nil {
		return nil, err
	}
	exec.countChunks = nil
	results := make([]*vector.Vector, 0, len(exec.state))
	defer func() {
		if retErr != nil {
			for _, v := range results {
				v.Free(exec.mp)
			}
		}
	}()
	for chunk := range exec.state {
		st := &exec.state[chunk]
		if exec.def.Final == nil {
			// State column 0 is the result. A NULL-initialized column marks
			// its whole capacity NULL; keep only the group rows.
			results = append(results, resultRows(st.vecs[0]))
			st.vecs[0] = nil
		} else {
			result, err := exec.newResult(int(st.length))
			if err != nil {
				return nil, err
			}
			results = append(results, result)
			if err = exec.def.Final(&exec.states, chunk, result); err != nil {
				return nil, err
			}
		}
		for i, v := range st.vecs {
			if v != nil {
				v.Free(exec.mp)
				st.vecs[i] = nil
			}
		}
		st.length = 0
		st.capacity = 0
	}
	exec.compactAt = nil
	exec.live = 0
	return results, nil
}

// appendFinal appends the result of each of the n groups of a chunk to out,
// for a Final: value returns it, or false for NULL.
func appendFinal[R any](out *vector.Vector, n int, value func(row int) (R, bool, error)) error {
	mp := out.MPool()
	base := out.Length()
	if err := out.PreExtend(n, mp); err != nil {
		return err
	}
	out.SetLength(base + n)
	vals := vector.MustFixedColNoTypeCheck[R](out)[base:]
	for row := range vals {
		v, ok, err := value(row)
		if err != nil {
			return err
		}
		vals[row] = v
		if !ok {
			if err = out.PreExtendNulls(base+n, mp); err != nil {
				return err
			}
			out.SetNull(uint64(base + row))
		}
	}
	return nil
}

// newResult returns an empty result vector with room for rows.
func (exec *groupAggExec) newResult(rows int) (*vector.Vector, error) {
	result, err := exec.allocation.newVector(exec.retType, exec.mp)
	if err != nil {
		return nil, err
	}
	if err = result.PreExtend(rows, exec.mp); err != nil {
		result.Free(exec.mp)
		return nil, err
	}
	return result, nil
}

// flushDistinct returns the results of a DISTINCT executor. Each group's
// saved distinct arguments are its rows: a COUNT counts them; any other
// aggregate runs Step over them into a scratch state, then Final. The
// scratch state and argument vector live until Flush returns.
func (exec *groupAggExec) flushDistinct() (_ []*vector.Vector, retErr error) {
	results := make([]*vector.Vector, 0, len(exec.state))
	defer func() {
		if retErr != nil {
			for _, v := range results {
				v.Free(exec.mp)
			}
		}
	}()
	if exec.def.Props.CountsDistinct {
		for chunk := range exec.state {
			result, err := exec.countDistinct(chunk)
			if err != nil {
				return nil, err
			}
			results = append(results, result)
		}
		return results, nil
	}

	var err error
	argType := exec.argTypes[0]
	arg := vector.NewVec(argType, exec.mp)
	defer arg.Free(exec.mp)
	if !argType.IsVarlen() {
		// One Step takes at most UnitLimit saved arguments: reserve no more
		// than the executor holds.
		saved := 0
		for chunk := range exec.state {
			st := &exec.state[chunk]
			for _, c := range st.argCnt[:st.length] {
				saved += int(c)
			}
			if saved >= hashmap.UnitLimit {
				break
			}
		}
		if err = arg.PreExtend(min(saved, hashmap.UnitLimit), exec.mp); err != nil {
			return nil, err
		}
	}
	args := []*vector.Vector{arg}
	var groups [hashmap.UnitLimit]uint64
	n := 0
	var scratch *groupAggExec
	defer func() {
		if scratch != nil {
			scratch.Free()
		}
	}()
	step := func() error {
		err := scratch.step(0, groups[:n], args)
		arg.CleanOnlyData()
		n = 0
		return err
	}
	for chunk := range exec.state {
		st := &exec.state[chunk]
		// A flushed executor is not filled again: each chunk takes a new
		// scratch state.
		if scratch != nil {
			scratch.Free()
		}
		if scratch, err = newGroupAggExec(exec.mp, exec.aggId, exec.def, false); err != nil {
			return nil, err
		}
		if err = scratch.growExact(int(st.length)); err != nil {
			return nil, err
		}
		for row := 0; row < int(st.length); row++ {
			err = st.iterWithValue(uint16(row), func(k, value []byte) error {
				payload := aggPayloadFromKeyValue(&exec.aggInfo, k, value)
				if argType.IsVarlen() {
					if err := vector.AppendBytes(arg, payload, false, exec.mp); err != nil {
						return err
					}
				} else {
					if len(payload) != argType.TypeSize() {
						return mpool.ErrAllocationAccountInvariant
					}
					arg.SetLength(n + 1)
					copy(arg.GetRawBytesAt(n), payload)
				}
				groups[n] = uint64(row + 1)
				n++
				if n == len(groups) {
					return step()
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
		if n > 0 {
			if err = step(); err != nil {
				return nil, err
			}
		}
		var flushed []*vector.Vector
		if flushed, err = scratch.Flush(); err != nil {
			return nil, err
		}
		switch len(flushed) {
		case 0:
			var result *vector.Vector
			if result, err = exec.newResult(0); err != nil {
				return nil, err
			}
			results = append(results, result)
		case 1:
			results = append(results, flushed[0])
		default:
			// A chunk's groups fit one scratch chunk.
			for _, v := range flushed {
				v.Free(exec.mp)
			}
			return nil, mpool.ErrAllocationAccountInvariant
		}
	}
	return results, nil
}

// countDistinct returns, for each group of chunk, its number of distinct
// arguments and the counts a spill added to it.
func (exec *groupAggExec) countDistinct(chunk int) (*vector.Vector, error) {
	st := &exec.state[chunk]
	rows := int(st.length)
	result, err := exec.newResult(rows)
	if err != nil {
		return nil, err
	}
	result.SetLength(rows)
	vals := vector.MustFixedColNoTypeCheck[int64](result)
	var contributions []int64
	if chunk < len(exec.distinctContributions) && exec.distinctContributions[chunk] != nil {
		contributions = vector.MustFixedColNoTypeCheck[int64](exec.distinctContributions[chunk])
	}
	for j := range vals {
		vals[j] = int64(st.argCnt[j])
		if contributions != nil {
			if contributions[j] > math.MaxInt64-vals[j] {
				result.Free(exec.mp)
				return nil, moerr.NewInternalErrorNoCtx("count distinct result overflow")
			}
			vals[j] += contributions[j]
		}
	}
	return result, nil
}

func (exec *groupAggExec) Free() {
	exec.freeSeed()
	for _, v := range exec.distinctContributions {
		if v != nil {
			v.Free(exec.mp)
		}
	}
	exec.distinctContributions = nil
	exec.aggExec.Free()
	exec.bulk = nil
	exec.compactAt = nil
	exec.live = 0
	if exec.def.Runtime != nil {
		exec.def.Runtime.Free()
	}
}

func (exec *groupAggExec) Size() int64 {
	size := exec.aggExec.Size()
	if exec.seed != nil {
		size += exec.seed.Size()
	}
	if exec.def.Runtime != nil {
		size += exec.def.Runtime.Size()
	}
	return size
}

// Combine leaves its source unchanged, so the window operator may snapshot a
// running state into several output groups.
func (*groupAggExec) sourcePreservingMerge() {}

// windowPrefixState allows window prefix snapshots, which copy state bytes,
// when every state column is fixed width.
func (exec *groupAggExec) windowPrefixState() *aggExec {
	if exec.saveArg || exec.object != nil {
		return nil
	}
	for _, typ := range exec.stateTypes {
		if typ.IsVarlen() {
			return nil
		}
	}
	return &exec.aggExec
}

func (exec *groupAggExec) PreflightBatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if exec.states.encode != nil {
		return exec.preflightEncoded(offset, groups, vectors)
	}
	if exec.saveArg {
		return exec.aggExec.PreflightBatchFill(offset, groups, vectors)
	}
	if exec.object != nil {
		return exec.preflightObjectFill(offset, groups, vectors)
	}
	if len(exec.varlena) == 0 {
		// Fixed-width state reserves nothing: aggExec's check, without its
		// call.
		if exec.allocation != nil && len(groups) > hashmap.UnitLimit {
			return mpool.ErrAllocationAccountInvalid
		}
		return nil
	}
	if exec.def.Props.VarlenaGrowth == GrowthReserved {
		if exec.allocation == nil {
			return nil
		}
		if len(groups) > hashmap.UnitLimit || len(vectors) < len(exec.argTypes) {
			return mpool.ErrAllocationAccountInvalid
		}
		if err := validatePreflightVectors(vectors, offset, len(groups)); err != nil {
			return err
		}
		return exec.def.ReserveFill(&exec.states, offset, groups, vectors)
	}
	return exec.preflightVarlenaFill(offset, groups, vectors)
}

func (exec *groupAggExec) preflightVarlenaFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if exec.allocation == nil {
		return nil
	}
	if len(groups) > hashmap.UnitLimit || len(vectors) < len(exec.argTypes) {
		return mpool.ErrAllocationAccountInvalid
	}
	for _, col := range exec.varlena {
		if err := validatePreflightVectors(vectors[col:col+1], offset, len(groups)); err != nil {
			return err
		}
	}
	return exec.reserveVarlena(exec.varlena, groups, func(col, i int) ([]byte, error) {
		row, err := preflightPhysicalRow(vectors[col], offset+i)
		if err != nil || vectors[col].IsNull(uint64(row)) {
			return nil, err
		}
		return vectors[col].GetRawBytesAt(row), nil
	})
}

func (exec *groupAggExec) PreflightBatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	if exec.object != nil && !exec.IsDistinct() {
		return exec.preflightObjectMerge(next, offset, groups)
	}
	if exec.saveArg {
		other, err := exec.mergeSource(next)
		if err != nil {
			return err
		}
		return exec.aggExec.PreflightBatchMerge(other, offset, groups)
	}
	if exec.def.Combine == nil {
		return exec.cannotMerge()
	}
	if len(exec.varlena) == 0 {
		return exec.aggExec.PreflightBatchMerge(next, offset, groups)
	}
	other, err := exec.mergeSource(next)
	if err != nil {
		return err
	}
	if exec.allocation == nil {
		return nil
	}
	if len(groups) > hashmap.UnitLimit || offset < 0 ||
		offset > other.GetNumGroups()-len(groups) {
		return mpool.ErrAllocationAccountInvalid
	}
	if exec.def.Props.VarlenaGrowth == GrowthReserved {
		return exec.def.ReserveMerge(&exec.states, groups, &other.states, offset)
	}
	return exec.reserveVarlena(exec.varlena, groups, func(col, i int) ([]byte, error) {
		x, y := other.getXY(uint64(offset + i))
		if x >= len(other.state) || int(y) >= int(other.state[x].length) {
			return nil, mpool.ErrAllocationAccountInvariant
		}
		source := other.state[x].vecs[col]
		if source.IsNull(uint64(y)) {
			return nil, nil
		}
		return source.GetRawBytesAt(int(y)), nil
	})
}

// reserveVarlena reserves, in each varlena state column, the bytes of
// every value routed to a group: value(col, i) is the value stored in column
// col of group groups[i], or nil.
func (ae *aggExec) reserveVarlena(
	varlena []int,
	groups []uint64,
	value func(col, i int) ([]byte, error),
) error {
	var needs [hashmap.UnitLimit]vectorAreaChunkCapacity
	needCount := 0
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		x, _, _, err := ae.validatePreflightTarget(group)
		if err != nil {
			return err
		}
		for _, col := range varlena {
			v, err := value(col, i)
			if err == nil {
				err = addVectorAreaCapacity(&needs, &needCount, x, col, v)
			}
			if err != nil {
				return err
			}
		}
	}
	return ae.applyVectorAreaCapacity(&needs, needCount)
}

// preflightObjectFill makes the object of each group a row reaches that has
// none (for a strict Object column, a row without a NULL argument), then
// runs the column's ReserveFill. When either fails, it frees the objects it
// made, so the state is as it was.
func (exec *groupAggExec) preflightObjectFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if exec.allocation == nil {
		return nil
	}
	if len(vectors) < len(exec.argTypes) {
		return mpool.ErrAllocationAccountInvalid
	}
	if err := validatePreflightVectors(vectors, offset, len(groups)); err != nil {
		return err
	}
	return exec.makeObjects(groups, func(i int) bool {
		if !exec.object.Strict {
			return true
		}
		for _, vec := range vectors {
			if vec.IsNull(uint64(offset + i)) {
				return false
			}
		}
		return true
	}, func() error {
		if exec.object.ReserveFill == nil {
			return nil
		}
		return exec.object.ReserveFill(&exec.states, offset, groups, vectors)
	})
}

// preflightObjectMerge makes the object of each group a source group that has
// one merges into, then runs the column's ReserveMerge.
func (exec *groupAggExec) preflightObjectMerge(next AggFuncExec, offset int, groups []uint64) error {
	other, err := exec.mergeSource(next)
	if err != nil {
		return err
	}
	if exec.allocation == nil {
		return nil
	}
	if len(groups) > hashmap.UnitLimit || offset < 0 ||
		offset > other.GetNumGroups()-len(groups) {
		return mpool.ErrAllocationAccountInvalid
	}
	return exec.makeObjects(groups, func(i int) bool {
		x, y := other.getXY(uint64(offset + i))
		return other.state[x].objects[y] != nil
	}, func() error {
		if exec.object.ReserveMerge == nil {
			return nil
		}
		return exec.object.ReserveMerge(&exec.states, groups, &other.states, offset)
	})
}

// makeObjects makes the missing object of each group groups[i] for which
// reaches(i), then calls reserve. The objects are pending: a group takes its
// object when Step or Combine reaches it. Objects an earlier preflight made
// that no group took are freed first, and when making or reserve fails, the
// objects made here are freed too.
func (exec *groupAggExec) makeObjects(groups []uint64, reaches func(i int) bool, reserve func() error) (err error) {
	exec.freePendingObjects()
	defer func() {
		if err != nil {
			exec.freePendingObjects()
		}
	}()
	if len(groups) > hashmap.UnitLimit {
		return mpool.ErrAllocationAccountInvalid
	}
	if exec.pendingObjects == nil {
		exec.pendingObjects = make(map[uint64]AggObject, hashmap.UnitLimit)
	}
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		x, y, state, err := exec.validatePreflightTarget(group)
		if err != nil {
			return err
		}
		if int(y) >= len(state.objects) {
			return mpool.ErrAllocationAccountInvariant
		}
		key := objectKey(x, y)
		if _, ok := exec.pendingObjects[key]; ok || state.objects[y] != nil || !reaches(i) {
			continue
		}
		obj, err := exec.object.New(exec.mp, exec.allocation)
		if err != nil {
			return err
		}
		exec.pendingObjects[key] = obj
	}
	return reserve()
}
