// Copyright 2024 Matrix Origin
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
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

func init() {
	RegisterAggregate(AggIdOfCountStar, ignoresDistinct(func(args []types.Type) (*AggregateDef, error) {
		return countStarDef(args), nil
	}))
	RegisterAggregate(AggIdOfCountColumn, func(args []types.Type) (*AggregateDef, error) {
		return countColumnDef(args, false)
	})
	RegisterAggregate(AggIdOfCountNullRows, func(args []types.Type) (*AggregateDef, error) {
		return countColumnDef(args, true)
	})
}

// countDef is the part COUNT(*) and COUNT(x) share: one int64 count per
// group, 0 for a group no row reached, which is the result. A statistics
// partial result is a count added to every group.
func countDef(args []types.Type) *AggregateDef {
	return &AggregateDef{
		Args:   args,
		Result: types.T_int64.ToType(),
		State:  []StateColumn{{Type: types.T_int64.ToType(), Init: InitZero}},
		Combine: func(dst *States, groups []uint64, src *States, srcOffset int) error {
			lastX := -1
			var vals []int64
			for i, grp := range groups {
				if grp == GroupNotMatched {
					continue
				}
				x1, y1 := dst.Pos(grp - 1)
				if x1 != lastX {
					lastX = x1
					vals = chunkArr[int64](dst.Column(x1, 0))
				}
				x2, y2 := src.Pos(uint64(srcOffset + i))
				vals[y1] += chunkRows[int64](src.Column(x2, 0))[y2]
			}
			return nil
		},
		Props: AggregateProps{
			CountsDistinct: true,
			StatsSeed: func(seed *States, value any) error {
				count, ok := value.(int64)
				if !ok {
					return moerr.NewInternalErrorNoCtxf("invalid extra information type %T", value)
				}
				chunkArr[int64](seed.Column(0, 0))[0] = count
				return nil
			},
		},
	}
}

// addGroupCount adds n to the count of the zero-based group.
func addGroupCount(s *States, group uint64, n int) {
	x, y := s.Pos(group)
	chunkArr[int64](s.Column(x, 0))[y] += int64(n)
}

// countStarDef counts rows.
func countStarDef(args []types.Type) *AggregateDef {
	def := countDef(args)
	def.Props.RowsOnly = true
	def.Step = func(s *States, _ int, groups []uint64, _ []*vector.Vector) error {
		s.ae.countRows(groups)
		return nil
	}
	def.Kernels.StepGroup = func(s *States, group uint64, _, n int, _ []*vector.Vector) error {
		addGroupCount(s, group, n)
		return nil
	}
	// A state of a few groups adds the caller's counts and counts nothing.
	def.Kernels.StepCounted = func(s *States, _ int, groups []uint64, _ []*vector.Vector, counts *[RowCountSlots]int64) error {
		if narrowDenseApplies(s.ae.state, false) {
			s.ae.addCounts(counts)
		} else {
			s.ae.countRows(groups)
		}
		return nil
	}
	return def
}

// countColumnDef counts the rows where args[0] is not NULL, or, for
// nullRows (AggIdOfCountNullRows), where it is: a COUNT(x) is then the rows
// of its group less those, and a column without NULLs costs nothing per row.
// Under DISTINCT it counts distinct argument tuples without a NULL.
func countColumnDef(args []types.Type, nullRows bool) (*AggregateDef, error) {
	def := countDef(args)
	if nullRows {
		def.Step = func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
			vec := args[0]
			switch {
			case vec.IsConstNull():
				s.ae.countRows(groups)
			case vec.IsConst() || !vec.HasNull():
			default:
				s.ae.countNullRows(groups, offset, vec.GetNulls().GetBitmap())
			}
			return nil
		}
		def.Kernels.StepGroup = func(s *States, group uint64, offset, n int, args []*vector.Vector) error {
			addGroupCount(s, group, n-nonNullRows(args[0], offset, n))
			return nil
		}
		return def, nil
	}
	// A column without NULLs counts as COUNT(*) does. The NULL-aware loop
	// runs only for a batch that has one. A constant that is not NULL has
	// none, whatever its bitmap holds.
	def.Step = func(s *States, offset int, groups []uint64, args []*vector.Vector) error {
		vec := args[0]
		switch {
		case vec.IsConstNull():
		case vec.IsConst() || !vec.HasNull():
			s.ae.countRows(groups)
		default:
			s.ae.countNonNullRows(groups, offset, vec.GetNulls().GetBitmap())
		}
		return nil
	}
	def.Kernels.StepGroup = func(s *States, group uint64, offset, n int, args []*vector.Vector) error {
		addGroupCount(s, group, nonNullRows(args[0], offset, n))
		return nil
	}
	// A batch without NULLs, into a state of a few groups, adds the
	// caller's counts.
	def.Kernels.StepCounted = func(s *States, offset int, groups []uint64, args []*vector.Vector, counts *[RowCountSlots]int64) error {
		vec := args[0]
		if vec.IsConstNull() || (!vec.IsConst() && vec.HasNull()) || !narrowDenseApplies(s.ae.state, false) {
			return def.Step(s, offset, groups, args)
		}
		s.ae.addCounts(counts)
		return nil
	}
	return def, nil
}

// addCounts adds counts[g] to the count of group g, for every group of the
// state's only chunk.
func (ae *aggExec) addCounts(counts *[RowCountSlots]int64) {
	vals := chunkArr[int64](ae.state[0].vecs[0])
	for g := 1; g <= int(ae.state[0].length); g++ {
		vals[g-1] += counts[g]
	}
}

// nonNullRows is the number of rows offset to offset+n-1 of vec that are
// not NULL. A constant's rows are all NULL or all not; its bitmap says
// nothing. A bitmap without NULLs is not read.
func nonNullRows(vec *vector.Vector, offset, n int) int {
	switch {
	case vec.IsConstNull():
		return 0
	case vec.IsConst() || !vec.HasNull():
		return n
	}
	return n - vec.GetNulls().CountRange(uint64(offset), uint64(offset+n))
}

// countNullRows adds each NULL row to its group, one bitmap word at a time:
// the cost is in the NULLs, not the rows.
func (ae *aggExec) countNullRows(groups []uint64, offset int, nulls *bitmap.Bitmap) {
	for len(groups) > 0 {
		part, word := countWord(groups, offset, nulls)
		for ; word != 0; word &= word - 1 {
			i := bits.TrailingZeros64(word)
			if i >= len(part) {
				// The word's other rows are not in this fill.
				break
			}
			if group := part[i]; group != GroupNotMatched {
				g := group - 1
				chunkArr[int64](ae.state[g>>aggBatchSizeShift].vecs[0])[g&aggBatchSizeMask]++
			}
		}
		groups = groups[len(part):]
		offset += len(part)
	}
}

const (
	// countTableSlots is the size of a local count table. Slot 0 takes the
	// rows that do not count; slot g takes group id g.
	countTableSlots = 32
	countTableMask  = countTableSlots - 1
	// countTableGroups is the largest state that counts through local
	// tables.
	countTableGroups = countTableSlots - 1
	// countTableRows keeps the uint16 counters of the four tables, which
	// take the rows in turn, from wrapping.
	countTableRows = 1 << 16
	// countMinRows is the batch size from which the loops that count four
	// rows at a time pay for their setup.
	countMinRows = 16
	// countUnroll is the number of rows one step of countManyChunks takes.
	countUnroll = 4
)

// countTables are four local count tables that take the rows in turn.
type countTables [4][countTableSlots]uint16

// countRows adds one to the count of each group in groups that is matched.
// It is the COUNT of a batch without NULLs: COUNT(*), and COUNT(col) when the
// batch of col has none.
//
// Adding one to a group's count in the state waits for the add before it to
// the same count, so rows of one group in a row count several times slower
// than rows of different groups. A state in one chunk therefore counts four
// rows at a time and keeps what repeats out of the state: a run of one group
// in a register, and the rows of a state of few groups, which repeat within
// a few rows whatever their order, in local tables. A state in several chunks
// goes through countManyChunks, unless the batch is too short for one step of
// its loop: finding the chunks would then cost more than the loop saves.
func (ae *aggExec) countRows(groups []uint64) {
	if len(ae.state) == 1 && len(groups) >= countMinRows {
		vals := chunkArr[int64](ae.state[0].vecs[0])[:ae.state[0].length]
		if len(vals) <= countTableGroups {
			countFewGroups(vals, groups)
		} else {
			countManyGroups(vals, groups)
		}
		return
	}
	if n := len(ae.state); len(groups) >= countUnroll && n > 1 {
		last := &ae.state[n-1]
		if len(ae.countChunks) != n || ae.countChunks[n-1] != countChunkAddr(last) {
			ae.refreshCountChunks()
		}
		countManyChunks(ae.countChunks, uint64(n-1)<<aggBatchSizeShift+uint64(last.length), groups)
		return
	}
	lastX := -1
	var vals []int64
	for _, group := range groups {
		if group == GroupNotMatched {
			continue
		}
		g := group - 1
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			vals = chunkArr[int64](ae.state[x].vecs[0])
		}
		vals[g&aggBatchSizeMask]++
	}
}

// countChunkAddr is the address of the first count of a chunk. The chunk may
// have no group yet, but has room for one.
func countChunkAddr(st *aggState) *int64 {
	return &vector.MustFixedColAsSlice[int64](st.vecs[0], 1)[0]
}

// refreshCountChunks brings ae.countChunks up to date after ae.state got
// more chunks, or its last chunk moved. Only the last chunk grows, so the
// chunks before the one that was the last are where they were. Free and Flush
// drop the addresses with the chunks.
//
//go:noinline
func (ae *aggExec) refreshCountChunks() {
	known := len(ae.countChunks) - 1
	if known < 0 || known >= len(ae.state) {
		known = 0
	}
	ae.countChunks = ae.countChunks[:known]
	for i := known; i < len(ae.state); i++ {
		st := &ae.state[i]
		if i < len(ae.state)-1 && (st.length != AggBatchSize ||
			st.vecs[0].Length() != AggBatchSize || st.vecs[0].Capacity() < AggBatchSize) {
			panic("incomplete COUNT chunk before last chunk")
		}
		ae.countChunks = append(ae.countChunks, countChunkAddr(st))
	}
}

// countManyChunks adds one to the count of each matched group of a state of
// total groups in several chunks, all but the last of them full.
//
// The counts of a large state are not in the cache. What makes them cheap is
// that the core loads many of them at once, and how many depends on how short
// the loop is: its window holds a fixed number of instructions and loads. A
// row therefore reads its group id, the address of its chunk and the count,
// nothing else, and one compare finds both the unmatched row, whose id wraps
// around, and an id out of range.
func countManyChunks(chunks []*int64, total uint64, groups []uint64) {
	base := &chunks[0]
	i := 0
	for ; i+countUnroll <= len(groups); i += countUnroll {
		a, b, c, d := groups[i]-1, groups[i+1]-1, groups[i+2]-1, groups[i+3]-1
		if a < total {
			*countAddr(base, a)++
		} else {
			checkUnmatched(a)
		}
		if b < total {
			*countAddr(base, b)++
		} else {
			checkUnmatched(b)
		}
		if c < total {
			*countAddr(base, c)++
		} else {
			checkUnmatched(c)
		}
		if d < total {
			*countAddr(base, d)++
		} else {
			checkUnmatched(d)
		}
	}
	for _, group := range groups[i:] {
		if g := group - 1; g < total {
			*countAddr(base, g)++
		} else {
			checkUnmatched(g)
		}
	}
}

// countAddr is the address of the count of the zero-based group g, which must
// be in range; chunks points to the first of the chunk addresses.
func countAddr(chunks **int64, g uint64) *int64 {
	return util.UnsafeAt(*util.UnsafeAt(chunks, g>>aggBatchSizeShift), g&aggBatchSizeMask)
}

// checkUnmatched panics unless g, a zero-based group out of range, is that of
// a row without a group.
func checkUnmatched(g uint64) {
	if g+1 != GroupNotMatched {
		panic("aggregate group out of range")
	}
}

// countFewGroups counts into vals, the state of at most countTableGroups
// groups. Four rows of one group lengthen a run; other rows go to the local
// tables.
func countFewGroups(vals []int64, groups []uint64) {
	// The run is kept in two variables so that it stays in registers.
	var runGroup uint64
	var runRows int64
	for len(groups) > 0 {
		part := groups[:min(len(groups), countTableRows)]
		groups = groups[len(part):]
		var local countTables
		i := 0
		for ; i+4 <= len(part); i += 4 {
			a, b, c, d := part[i], part[i+1], part[i+2], part[i+3]
			if (a^b)|(a^c)|(a^d) == 0 {
				if a != runGroup {
					if runGroup != GroupNotMatched {
						vals[runGroup-1] += runRows
					}
					runGroup, runRows = a, 0
				}
				runRows += 4
				continue
			}
			local[0][a&countTableMask]++
			local[1][b&countTableMask]++
			local[2][c&countTableMask]++
			local[3][d&countTableMask]++
		}
		for _, group := range part[i:] {
			local[0][group&countTableMask]++
		}
		local.addTo(vals)
	}
	if runGroup != GroupNotMatched {
		vals[runGroup-1] += runRows
	}
}

// addTo adds the tables to vals.
func (local *countTables) addTo(vals []int64) {
	for g := range vals {
		vals[g] += int64(local[0][g+1]) + int64(local[1][g+1]) + int64(local[2][g+1]) + int64(local[3][g+1])
	}
}

// countManyGroups counts into vals, one state chunk. Four rows of one group
// lengthen a run; other rows each add one to their group.
func countManyGroups(vals []int64, groups []uint64) {
	var runGroup uint64
	var runRows int64
	i := 0
	for ; i+4 <= len(groups); i += 4 {
		a, b, c, d := groups[i], groups[i+1], groups[i+2], groups[i+3]
		if (a^b)|(a^c)|(a^d) == 0 {
			if a != runGroup {
				if runGroup != GroupNotMatched {
					vals[runGroup-1] += runRows
				}
				runGroup, runRows = a, 0
			}
			runRows += 4
			continue
		}
		if a != GroupNotMatched {
			vals[a-1]++
		}
		if b != GroupNotMatched {
			vals[b-1]++
		}
		if c != GroupNotMatched {
			vals[c-1]++
		}
		if d != GroupNotMatched {
			vals[d-1]++
		}
	}
	if runGroup != GroupNotMatched {
		vals[runGroup-1] += runRows
	}
	for _, group := range groups[i:] {
		if group != GroupNotMatched {
			vals[group-1]++
		}
	}
}

// countNonNullRows adds one to the count of each group in groups that is
// matched and whose row, offset+i, is not in nulls. It is the COUNT(col) of
// a batch that has NULLs. A state in one chunk takes the rows of one bitmap
// word at a time: a word without NULLs counts as a batch without NULLs does.
func (ae *aggExec) countNonNullRows(groups []uint64, offset int, nulls *bitmap.Bitmap) {
	if len(ae.state) == 1 && len(groups) >= countMinRows {
		vals := chunkArr[int64](ae.state[0].vecs[0])[:ae.state[0].length]
		if len(vals) <= countTableGroups {
			countFewGroupsNonNull(vals, groups, offset, nulls)
		} else {
			countManyGroupsNonNull(vals, groups, offset, nulls)
		}
		return
	}
	lastX := -1
	var vals []int64
	for i, group := range groups {
		if group == GroupNotMatched || nulls.Contains(uint64(offset+i)) {
			continue
		}
		g := group - 1
		x := int(g >> aggBatchSizeShift)
		if x != lastX {
			lastX = x
			vals = chunkArr[int64](ae.state[x].vecs[0])
		}
		vals[g&aggBatchSizeMask]++
	}
}

// countWord returns the rows of groups that share the bitmap word of the
// row offset, and that word with the row at bit 0.
func countWord(groups []uint64, offset int, nulls *bitmap.Bitmap) ([]uint64, uint64) {
	bit := uint(offset) & 63
	return groups[:min(len(groups), 64-int(bit))], nulls.Word(offset>>6) >> bit
}

// countFewGroupsNonNull counts into vals, the state of at most
// countTableGroups groups, through the local tables. A NULL row goes to
// slot 0.
func countFewGroupsNonNull(vals []int64, groups []uint64, offset int, nulls *bitmap.Bitmap) {
	for len(groups) > 0 {
		rows := groups[:min(len(groups), countTableRows)]
		groups = groups[len(rows):]
		var local countTables
		for len(rows) > 0 {
			part, word := countWord(rows, offset, nulls)
			if word == 0 {
				i := 0
				for ; i+4 <= len(part); i += 4 {
					local[0][part[i]&countTableMask]++
					local[1][part[i+1]&countTableMask]++
					local[2][part[i+2]&countTableMask]++
					local[3][part[i+3]&countTableMask]++
				}
				for _, group := range part[i:] {
					local[0][group&countTableMask]++
				}
			} else {
				for i, group := range part {
					// All ones for a row that is not NULL.
					keep := -(^word >> uint(i) & 1)
					local[i&3][group&countTableMask&keep]++
				}
			}
			rows = rows[len(part):]
			offset += len(part)
		}
		local.addTo(vals)
	}
}

// countManyGroupsNonNull counts into vals, one state chunk.
func countManyGroupsNonNull(vals []int64, groups []uint64, offset int, nulls *bitmap.Bitmap) {
	for len(groups) > 0 {
		part, word := countWord(groups, offset, nulls)
		if word == 0 {
			countManyGroups(vals, part)
		} else {
			for i, group := range part {
				if group != GroupNotMatched {
					vals[group-1] += int64(^word >> uint(i) & 1)
				}
			}
		}
		groups = groups[len(part):]
		offset += len(part)
	}
}
