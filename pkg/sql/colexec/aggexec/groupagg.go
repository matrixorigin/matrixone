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
	// one and bulk are reused group vectors for the row and whole-vector
	// forms of fill and merge.
	one  [1]uint64
	bulk []uint64
	// seed is the statistics partial result given by SetExtraInformation,
	// combined into every group at Flush.
	seed *groupAggExec
	// varlena lists the varlena state columns. compactAt[chunk][col] is the
	// area size of a varlena column at which to look for stale bytes.
	varlena   []int
	compactAt []compactThresholds
}

type compactThresholds [len(vectorAreaChunkCapacity{}.bytes)]int

// varlenaCompactionSlack is how far a varlena state column's area may exceed
// its live bytes before the executor compacts it.
const varlenaCompactionSlack = 1 << 20

func newGroupAggExec(mp *mpool.MPool, id int64, def *AggregateDef) (*groupAggExec, error) {
	if def == nil || def.Step == nil || def.Combine == nil || len(def.State) == 0 {
		return nil, moerr.NewInternalErrorNoCtxf("aggregate %d has an incomplete definition", id)
	}
	if def.Final == nil &&
		(len(def.State) != 1 || !def.State[0].Type.Eq(def.Result)) {
		return nil, moerr.NewInternalErrorNoCtxf(
			"aggregate %d needs a Final: its state is not its result", id)
	}
	stateTypes := make([]types.Type, len(def.State))
	var varlena []int
	for i, col := range def.State {
		if col.Init != def.State[0].Init {
			return nil, moerr.NewNotSupportedNoCtxf(
				"aggregate %d: state columns with different initial values", id)
		}
		if col.Type.IsVarlen() {
			// The preflight reserves at most three varlena columns per chunk.
			if def.Props.VarlenaGrowth != GrowthArgBytes || i >= len(def.Args) ||
				!def.Args[i].Eq(col.Type) || i >= len(vectorAreaChunkCapacity{}.bytes) {
				return nil, moerr.NewNotSupportedNoCtxf(
					"aggregate %d: varlena state column %d without a growth bound", id, i)
			}
			varlena = append(varlena, i)
		}
		stateTypes[i] = col.Type
	}
	exec := &groupAggExec{def: def, varlena: varlena}
	exec.mp = mp
	exec.aggInfo = aggInfo{
		aggId:      id,
		argTypes:   def.Args,
		retType:    def.Result,
		stateTypes: stateTypes,
		emptyNull:  def.State[0].Init == InitNull,
	}
	exec.states.ae = &exec.aggExec
	return exec, nil
}

func (exec *groupAggExec) Fill(groupIndex int, row int, vectors []*vector.Vector) error {
	exec.one[0] = uint64(groupIndex + 1)
	return exec.step(row, exec.one[:], vectors)
}

func (exec *groupAggExec) step(offset int, groups []uint64, vectors []*vector.Vector) error {
	err := exec.def.Step(&exec.states, offset, groups, vectors)
	exec.compactGroups(groups)
	return err
}

func (exec *groupAggExec) BulkFill(groupIndex int, vectors []*vector.Vector) error {
	n := 0
	if len(vectors) > 0 {
		n = vectors[0].Length()
	}
	exec.bulk = slices.Grow(exec.bulk[:0], n)[:n]
	g := uint64(groupIndex + 1)
	for i := range exec.bulk {
		exec.bulk[i] = g
	}
	return exec.step(0, exec.bulk, vectors)
}

func (exec *groupAggExec) BatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	return exec.step(offset, groups, vectors)
}

func (exec *groupAggExec) mergeSource(next AggFuncExec) (*groupAggExec, error) {
	other, ok := next.(*groupAggExec)
	if !ok || other.aggId != exec.aggId ||
		!slices.EqualFunc(other.stateTypes, exec.stateTypes, types.Type.Eq) {
		return nil, moerr.NewInternalErrorNoCtx("cannot merge incompatible aggregate states")
	}
	return other, nil
}

func (exec *groupAggExec) Merge(next AggFuncExec, groupIdx1, groupIdx2 int) error {
	exec.one[0] = uint64(groupIdx1 + 1)
	return exec.BatchMerge(next, groupIdx2, exec.one[:])
}

func (exec *groupAggExec) BatchMerge(next AggFuncExec, offset int, groups []uint64) error {
	other, err := exec.mergeSource(next)
	if err != nil {
		return err
	}
	err = exec.def.Combine(&exec.states, groups, &other.states, offset)
	exec.compactGroups(groups)
	return err
}

// compactGroups compacts the varlena state of the chunks groups touch when
// replaced values have left more stale bytes than live ones.
func (exec *groupAggExec) compactGroups(groups []uint64) {
	if len(exec.varlena) == 0 {
		return
	}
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
			if compact, err := vec.CloneToFlatCompact(exec.mp); err == nil {
				vec.Free(exec.mp)
				*vec = *compact
			}
		}
		at[col] = 2*live + varlenaCompactionSlack
	}
}

// SetExtraInformation takes a statistics partial result. The last one given
// is the one Flush applies.
func (exec *groupAggExec) SetExtraInformation(value any, _ int) error {
	if exec.def.Props.StatsSeed == nil {
		return nil
	}
	seed, err := newGroupAggExec(exec.mp, exec.aggId, exec.def)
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
	defer exec.freeSeed()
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
func (exec *groupAggExec) Flush() (_ []*vector.Vector, retErr error) {
	if err := exec.applySeed(); err != nil {
		return nil, err
	}
	results := make([]*vector.Vector, 0, len(exec.state))
	defer func() {
		if retErr != nil {
			for _, v := range results {
				v.Free(exec.mp)
			}
		}
	}()
	for chunk := range exec.state {
		var result *vector.Vector
		if exec.def.Final == nil {
			// The state column is the result. A NULL-initialized column marks
			// its whole capacity NULL; keep only the group rows.
			result = resultRows(exec.states.TakeColumn(chunk, 0))
		} else {
			var err error
			if result, err = exec.def.Final(&exec.states, chunk); err != nil {
				return nil, err
			}
		}
		results = append(results, result)
		st := &exec.state[chunk]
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
	return results, nil
}

func (exec *groupAggExec) Free() {
	exec.freeSeed()
	exec.aggExec.Free()
	exec.bulk = nil
	exec.compactAt = nil
}

func (exec *groupAggExec) Size() int64 {
	size := exec.aggExec.Size()
	if exec.seed != nil {
		size += exec.seed.Size()
	}
	return size
}

// Combine leaves its source unchanged, so the window operator may snapshot a
// running state into several output groups.
func (*groupAggExec) sourcePreservingMerge() {}

// windowPrefixState allows window prefix snapshots, which copy state bytes,
// when every state column is fixed width.
func (exec *groupAggExec) windowPrefixState() *aggExec {
	for _, typ := range exec.stateTypes {
		if typ.IsVarlen() {
			return nil
		}
	}
	return &exec.aggExec
}

func (exec *groupAggExec) PreflightBatchFill(offset int, groups []uint64, vectors []*vector.Vector) error {
	if len(exec.varlena) == 0 {
		return exec.aggExec.PreflightBatchFill(offset, groups, vectors)
	}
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
	return exec.preflightArgBytes(groups, func(col, i int) ([]byte, error) {
		row, err := preflightPhysicalRow(vectors[col], offset+i)
		if err != nil || vectors[col].IsNull(uint64(row)) {
			return nil, err
		}
		return vectors[col].GetRawBytesAt(row), nil
	})
}

func (exec *groupAggExec) PreflightBatchMerge(next AggFuncExec, offset int, groups []uint64) error {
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
	return exec.preflightArgBytes(groups, func(col, i int) ([]byte, error) {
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

// preflightArgBytes reserves, in each varlena state column, the bytes of
// every value routed to a group: GrowthArgBytes bounds the growth by them.
func (exec *groupAggExec) preflightArgBytes(
	groups []uint64,
	value func(col, i int) ([]byte, error),
) error {
	var needs [hashmap.UnitLimit]vectorAreaChunkCapacity
	needCount := 0
	for i, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		x, _, _, err := exec.validatePreflightTarget(group)
		if err != nil {
			return err
		}
		for _, col := range exec.varlena {
			v, err := value(col, i)
			if err == nil {
				err = addVectorAreaCapacity(&needs, &needCount, x, col, v)
			}
			if err != nil {
				return err
			}
		}
	}
	return exec.applyVectorAreaCapacity(&needs, needCount)
}
