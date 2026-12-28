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

package mergecte

import (
	"cmp"
	"math/bits"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	// bitMatrixFloor is the size up to which a bit matrix is kept however
	// sparse it is: a search starts with few pairs over many numbers.
	bitMatrixFloor = 1 << 20
	// Rows are cut from blocks of 4 KiB, each block twice as large as the
	// one before up to 1 MiB, so that there are few allocations.
	firstBlockWords = 512
	lastBlockWords  = 1 << 17
	// rowEntryBytes is the size of a row in the directories: a slice header
	// and a block number.
	rowEntryBytes = 24 + 4
)

// bitMatrix finds the new rows of a key of two integer columns. The values of
// each column are numbered densely in the order they come, NULL as 0, and a
// pair of numbers (a, b) is bit b of row a. Few sources over many vertices
// set most bits of their rows, so a pair takes about a bit instead of a cell
// of a hash table, and the integer tables that number the values stay small.
//
// The matrix is for small data: with an allocation account, its pairs move to
// packed keys, which then take all later rows, once their packed keys would
// take more than a quarter of the memory left (see large). They move as well,
// past the first MiB, when the matrix with its numbering would take more
// memory than packed keys for the same pairs, as with many sources of a few
// targets each, or when its rows would take more than a quarter of packed
// keys (see sparse). Any move is made only if it fits in the memory left (see
// moveFits), and before the matrix grows into the room its move needs (see
// lastChance); it frees the numbering first and each block once replayed.
// Density alone does not decide, nor the numbering: a search over a few
// sources starts with as many pairs as targets, whose numbering alone costs
// half of packed keys, and few bits set in each row.
type bitMatrix struct {
	proc    *process.Process
	ctr     *container
	mp      *mpool.MPool
	columns [2]numbering
	// rows[a] holds the bits of row a. It is cut from block rowBlock[a] of the
	// blocks allocated from mp, spare is what is left of the last one, and
	// words is the size of all of them. A row that grows moves to a new place
	// and leaves the old one unused.
	rows     [][]uint64
	rowBlock []int32
	blocks   [][]uint64
	spare    []uint64
	words    int64
	pairs    int64
	// nullPairs counts the pairs with a NULL, which packed keys keep in a
	// table of their own.
	nullPairs int64
	// maxNumbers is the most numbers a column can have: its values must fit
	// in one allocation.
	maxNumbers uint64
	packed     *packedKeys
	denseRows  int // recent candidates with few new pairs and no new numbers
}

// numbering numbers the values of a column: 1, 2, ... in the order they come,
// 0 for NULL.
type numbering struct {
	typ      types.Type
	table    *hashmap.IntHashMap
	iterator hashmap.Iterator
	key      [1]*vector.Vector
	// values[n] is the value numbered n, as the bits of its type.
	values []uint64
	// numbers holds the numbers of the rows of the last unit, and next the
	// count of numbers before it.
	numbers [hashmap.UnitLimit]uint64
	next    uint64
}

// bitMatrixMinRoom is the least memory left to an operator with an allocation
// account for a bit matrix, 64 times its floor. A statement gets at least this
// much. Tests lower it.
var bitMatrixMinRoom uint64 = 64 * bitMatrixFloor

// useBitMatrix reports whether the rows of these columns can be deduplicated
// in a bit matrix: two integer columns, on a machine whose integer tables tell
// values apart exactly.
func useBitMatrix(vecs []*vector.Vector) bool {
	return hashtable.Int64BatchHashExact && len(vecs) == 2 &&
		isIntegerKey(vecs[0].GetType().Oid) && isIntegerKey(vecs[1].GetType().Oid)
}

// roomForBitMatrix reports whether an operator with an allocation account has
// bitMatrixMinRoom left in it and in the memory of the statement and the CN.
// Without an account it has.
func (ctr *container) roomForBitMatrix(proc *process.Process) bool {
	room, limited := ctr.room(proc)
	return !limited || room >= bitMatrixMinRoom
}

// room returns how much more an operator with an allocation account may
// allocate: the least of what is left in the account and in the memory of the
// statement and the CN. Without an account there is no limit.
func (ctr *container) room(proc *process.Process) (uint64, bool) {
	room, accounted := ctr.allocation.AccountRoom()
	if !accounted {
		return 0, false
	}
	budget, err := proc.GetExecutionAllocationBudget()
	if err != nil {
		return 0, true
	}
	available, ok := budget.(interface{ AvailableMemory() (uint64, error) })
	if !ok {
		return 0, true
	}
	memory, err := available.AvailableMemory()
	if err != nil {
		return 0, true
	}
	return min(room, memory), true
}

func newBitMatrix(proc *process.Process, ctr *container, vecs []*vector.Vector) (*bitMatrix, error) {
	mp, err := ctr.allocation.MP(proc)
	if err != nil {
		return nil, err
	}
	k := &bitMatrix{proc: proc, ctr: ctr, mp: mp, maxNumbers: uint64(mpool.MaxAllocationSize()) / 8}
	for c := range k.columns {
		table, err := ctr.allocation.NewIntHashMap(proc)
		if err != nil {
			k.free()
			return nil, err
		}
		k.columns[c].table, k.columns[c].iterator = table, table.NewIterator()
		k.columns[c].typ = *vecs[c].GetType()
	}
	return k, nil
}

// insert adds the rows a unit at a time. Once the pairs have moved, packed
// keys take the rest of the rows at once, so that they can split the work.
func (k *bitMatrix) insert(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap) error {
	if k.packed != nil || k.ctr.dedupWorkers < 2 {
		return k.insertUnits(vecs, start, n, inserted, 0, [2][]uint64{})
	}
	before := k.pairs
	numbers := k.columns[0].table.GroupCount() + k.columns[1].table.GroupCount()
	split := n / (2 * hashmap.UnitLimit) * hashmap.UnitLimit
	var hints [2][]uint64
	if k.canProbe(vecs, n) {
		if err := k.proc.Ctx.Err(); err != nil {
			return err
		}
		hints = k.probe(vecs, start, n, split)
		if err := k.proc.Ctx.Err(); err != nil {
			return err
		}
		if hints[0] == nil {
			k.denseRows = 0
		}
	}
	err := k.insertUnits(vecs, start, n, inserted, split, hints)
	if err != nil || k.packed != nil || k.pairs-before > int64(n/16) ||
		numbers != k.columns[0].table.GroupCount()+k.columns[1].table.GroupCount() {
		k.denseRows = 0
	} else if n >= parallelRows && k.denseRows < defaultSplitRows {
		k.denseRows += n
	}
	return err
}

// Keep the original unit boundaries even for a unit of known duplicates.
// A move can occur before or after any unit. Packed keys take the entire
// remaining suffix, ignoring any unused hints.
func (k *bitMatrix) insertUnits(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap, split int, hints [2][]uint64) error {
	for i := 0; i < n; i += hashmap.UnitLimit {
		if k.packed != nil {
			return k.packed.insert(vecs, start+i, n-i, inserted)
		}
		rows := min(n-i, hashmap.UnitLimit)
		part := 0
		if i >= split {
			part = 1
		}
		misses := hints[part]
		end := 0
		for end < len(misses) && int(misses[end]>>48) < i+rows {
			end++
		}
		hints[part] = misses[end:]
		if err := k.insertUnit(vecs, start+i, rows, inserted, misses[:end]); err != nil {
			return err
		}
	}
	return nil
}

// insertUnit adds the n rows of vecs from start, at most hashmap.UnitLimit.
func (k *bitMatrix) insertUnit(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap, misses []uint64) error {
	if k.packed == nil && (k.columns[0].full(n, k.maxNumbers) || k.columns[1].full(n, k.maxNumbers)) {
		if err := k.convert(); err != nil {
			return err
		}
	}
	if k.packed != nil {
		return k.packed.insert(vecs, start, n, inserted)
	}
	// The room left may have shrunk since the last unit: large data moves
	// before the unit can take the room its move needs.
	if k.large() && k.moveFits() {
		if err := k.convert(); err != nil {
			return err
		}
		return k.packed.insert(vecs, start, n, inserted)
	}
	if misses != nil {
		// Known numbers and existing words. Repeat the bit check because
		// multiple input rows may name the same previously unseen pair.
		for _, m := range misses {
			source, target := uint64(uint16(m>>32)), uint64(uint32(m))
			if k.setPair(k.rows[source], source, target) {
				inserted.Add(uint64(start + int(m>>48)%hashmap.UnitLimit))
			}
		}
	} else if err := k.insertRows(vecs, start, n, inserted); err != nil {
		return err
	}
	if k.packed == nil && (k.sparse(0, 0, 0) || k.large()) && k.moveFits() {
		return k.convert()
	}
	return nil
}

func (k *bitMatrix) insertRows(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap) error {
	sources, err := k.columns[0].number(vecs[0], start, n)
	if err != nil {
		return err
	}
	targets, err := k.columns[1].number(vecs[1], start, n)
	if err != nil {
		return err
	}
	// The values of the new numbers are kept only after a check of what they
	// add, as the move keeps them. Until then the matrix can still move and
	// give the unit to packed keys.
	if grow := k.columns[0].growth(k.maxNumbers) + k.columns[1].growth(k.maxNumbers); grow > 0 && (k.sparse(0, 0, grow) && k.moveFits() || k.lastChance(grow)) {
		if err := k.convert(); err != nil {
			return err
		}
		return k.packed.insert(vecs, start, n, inserted)
	}
	for c := range k.columns {
		if err := k.columns[c].keep(vecs[c], start, k.mp, k.maxNumbers); err != nil {
			return err
		}
	}
	if count := int(k.columns[0].table.GroupCount()) + 1; count > len(k.rows) {
		// The directories grow as GrowAnalyticSlice grows them: at least
		// twice. Move before they do if that leaves the matrix too sparse.
		directories := int64(max(count, 2*cap(k.rows))-cap(k.rows)) * rowEntryBytes
		if count > cap(k.rows) && (k.sparse(0, directories, 0) && k.moveFits() || k.lastChance(directories)) {
			if err := k.convert(); err != nil {
				return err
			}
			return k.packed.insert(vecs, start, n, inserted)
		}
		if k.rows, err = colexec.GrowAnalyticSlice(k.rows, count, k.proc, &k.ctr.directories); err != nil {
			return err
		}
		if k.rowBlock, err = colexec.GrowAnalyticSlice(k.rowBlock, count, k.proc, &k.ctr.directories); err != nil {
			return err
		}
	}
	for i, source := range sources {
		target := targets[i]
		word := target / 64
		row := k.rows[source]
		if word >= uint64(len(row)) {
			if row, err = k.grow(source, word); err != nil {
				return err
			}
			if row == nil {
				// The matrix got sparse and became packed keys.
				return k.packed.insert(vecs, start+i, n-i, inserted)
			}
		}
		if k.setPair(row, source, target) {
			inserted.Add(uint64(start + i))
		}
	}
	return nil
}

func (k *bitMatrix) setPair(row []uint64, source, target uint64) bool {
	word, bit := target/64, uint64(1)<<(target%64)
	if row[word]&bit == 0 {
		row[word] |= bit
		k.pairs++
		if source == 0 || target == 0 {
			k.nullPairs++
		}
		return true
	}
	return false
}

// grow makes row source long enough for word, and returns it. Unless the
// matrix would get too sparse: then it moves to packed keys and returns nil.
func (k *bitMatrix) grow(source, word uint64) ([]uint64, error) {
	row := k.rows[source]
	// At least twice as long, so that the space a row leaves behind is less
	// than its own.
	length := int(max(word+1, 2*uint64(len(row))))
	if length > len(k.spare) {
		block := length
		if len(k.blocks) == 0 {
			block = max(block, firstBlockWords)
		} else {
			block = max(block, min(2*len(k.blocks[len(k.blocks)-1]), lastBlockWords))
		}
		if k.sparse(int64(block), 0, 0) && k.moveFits() || k.lastChance(8*int64(block)) {
			return nil, k.convert()
		}
		data, err := k.mp.Alloc(8*block, true)
		if err != nil {
			return nil, err
		}
		k.spare = types.DecodeSlice[uint64](data)
		clear(k.spare)
		if k.blocks, err = colexec.GrowAnalyticSlice(k.blocks, len(k.blocks)+1, k.proc, &k.ctr.directories); err != nil {
			k.mp.Free(data)
			k.spare = nil
			return nil, err
		}
		k.blocks[len(k.blocks)-1] = k.spare
		k.words += int64(block)
	}
	grown := k.spare[:length:length]
	k.spare = k.spare[length:]
	copy(grown, row)
	k.rows[source] = grown
	k.rowBlock[source] = int32(len(k.blocks) - 1)
	return grown, nil
}

// sparse reports whether the matrix, with more words of rows, bytes of
// directories and bytes of values, is not worth keeping past the first MiB:
// it would take more bytes than the tables of packed keys grown for its
// pairs, or its rows and their directories, which a move holds while it
// builds packed keys, more than a quarter of them. The tables that number
// the values do not count in that quarter: a move frees them first, and a
// search from a few sources starts with about as many values as pairs.
func (k *bitMatrix) sparse(words, directories, values int64) bool {
	total := 8*(k.words+words) + k.overhead() + directories + values
	if total <= bitMatrixFloor {
		return false
	}
	packed := k.packedBytes()
	rows := 8*(k.words+words) + int64(colexec.AnalyticSliceBytes(k.rows)+colexec.AnalyticSliceBytes(k.rowBlock)) + directories
	return total > packed || rows > packed/4
}

// large reports whether the pairs are large for the memory left: with an
// allocation account, their packed keys would take more than a quarter of the
// room left. They then move to packed keys, as large data does.
func (k *bitMatrix) large() bool {
	room, limited := k.ctr.room(k.proc)
	return limited && uint64(k.packedBytes()) > room/4
}

// lastChance reports whether the matrix must move before it grows by bytes:
// the move fits in the room left now, but would not after the growth.
func (k *bitMatrix) lastChance(bytes int64) bool {
	room, limited := k.ctr.room(k.proc)
	if !limited {
		return false
	}
	need := max(k.moveNeeds(), 0)
	return uint64(need) <= room && room-uint64(need) < uint64(bytes)
}

// moveFits reports whether a move to packed keys fits in the room left now.
// Every move the matrix chooses needs it: the room can shrink between two
// units as other operators of the statement allocate, and a matrix whose
// move does not fit still serves. Without an allocation account it fits.
func (k *bitMatrix) moveFits() bool {
	room, limited := k.ctr.room(k.proc)
	return !limited || k.moveNeeds() <= 0 || uint64(k.moveNeeds()) <= room
}

// moveNeeds is what a move allocates besides what the matrix holds: the
// packed tables with the old cells they keep while they grow, the order of
// the rows, the scratch and the vectors of the replay, less the tables of the
// numbering, which it frees first.
func (k *bitMatrix) moveNeeds() int64 {
	// Packed keys always create the table of the pairs without NULL.
	need := packedPeak(max(k.pairs-k.nullPairs, 1)) + packedPeak(k.nullPairs) +
		4*int64(len(k.rows)) + 24*int64(len(k.blocks)+1) + replayBytes
	for c := range k.columns {
		if table := k.columns[c].table; table != nil {
			need -= table.Size()
		}
	}
	return need
}

// replayBytes bounds the vectors and the bitmap of a replay, a unit of rows
// of two 8-byte columns with their NULLs, and the tables' descriptors.
const replayBytes = 8 << 10

// packedPeak is the most a table of packed keys takes while it grows to count
// keys: a table that grows keeps its old cells while it copies them, unless
// they fill blocks of 4 MiB, which it reuses.
func packedPeak(count int64) int64 {
	if count == 0 {
		return 0
	}
	size := int64(hashtable.EstimateStringHashMapSize(uint64(count)))
	if size > int64(hashtable.StringHashMapInitialAllocationBytes()) && size <= 4<<20 {
		size += size / 2
	}
	return size
}

// packedBytes is the size of the tables of packed keys grown for the pairs:
// one for the pairs without NULL, one for those with.
func (k *bitMatrix) packedBytes() int64 {
	size := hashtable.EstimateStringHashMapSize(uint64(k.pairs - k.nullPairs))
	if k.nullPairs > 0 {
		size += hashtable.EstimateStringHashMapSize(uint64(k.nullPairs))
	}
	return int64(size)
}

// overhead is the size of the numbering and of the directories.
func (k *bitMatrix) overhead() int64 {
	size := int64(colexec.AnalyticSliceBytes(k.rows) + colexec.AnalyticSliceBytes(k.rowBlock) +
		colexec.AnalyticSliceBytes(k.blocks))
	for c := range k.columns {
		if table := k.columns[c].table; table != nil {
			size += table.Size()
		}
		size += 8 * int64(len(k.columns[c].values))
	}
	return size
}

// convert moves the pairs to packed keys. The tables that number the values
// are freed first: the pairs need only the values. On error the matrix is
// freed too, and nothing more can be inserted.
func (k *bitMatrix) convert() error {
	if err := k.proc.Ctx.Err(); err != nil {
		return err
	}
	for c := range k.columns {
		k.columns[c].freeTable()
	}
	packed, err := newPackedKeys(k.proc, k.ctr)
	if err == nil {
		if err = k.replay(packed); err != nil {
			packed.free()
		}
	}
	k.freeMatrix()
	if err != nil {
		return err
	}
	k.packed = packed
	return nil
}

// replay inserts every pair of the matrix into packed, as rows of the types of
// the columns.
func (k *bitMatrix) replay(packed *packedKeys) error {
	mp := k.mp
	var vecs [2]*vector.Vector
	var inserted bitmap.Bitmap
	defer func() {
		for _, vec := range vecs {
			if vec != nil {
				vec.Free(mp)
			}
		}
		inserted.Free()
	}()
	if err := inserted.InitWithSize(hashmap.UnitLimit, mp); err != nil {
		return err
	}
	for c := range vecs {
		vecs[c] = vector.NewVec(k.columns[c].typ, mp)
		if err := vecs[c].PreExtend(hashmap.UnitLimit, mp); err != nil {
			return err
		}
		vecs[c].SetLength(hashmap.UnitLimit)
	}
	rows := 0
	flush := func() error {
		if err := k.proc.Ctx.Err(); err != nil {
			return err
		}
		for _, vec := range vecs {
			vec.SetLength(rows)
		}
		err := packed.insert(vecs[:], 0, rows, &inserted)
		for _, vec := range vecs {
			vec.CleanOnlyData()
			vec.SetLength(hashmap.UnitLimit)
		}
		rows = 0
		return err
	}
	// The rows of each block, so that a block is freed once they are copied,
	// and the pairs in it.
	scratch := uint64(len(k.blocks)+1) * (4 + 8 + 4 + 8)
	if err := k.ctr.directories.ReserveMetadata(k.proc, scratch); err != nil {
		return err
	}
	defer k.ctr.directories.ReleaseMetadata(scratch)
	starts := make([]int32, len(k.blocks)+1)
	pairs := make([]int, len(k.blocks))
	for source, row := range k.rows {
		if source%1024 == 0 {
			if err := k.proc.Ctx.Err(); err != nil {
				return err
			}
		}
		if len(row) > 0 {
			starts[k.rowBlock[source]+1]++
			for _, word := range row {
				pairs[k.rowBlock[source]] += bits.OnesCount64(word)
			}
		}
	}
	for b := range k.blocks {
		starts[b+1] += starts[b]
	}
	order, err := colexec.GrowAnalyticSlice[int32](nil, int(starts[len(k.blocks)]), k.proc, &k.ctr.directories)
	if err != nil {
		return err
	}
	defer k.ctr.directories.ReleaseMetadata(colexec.AnalyticSliceBytes(order))
	next := slices.Clone(starts)
	for source, row := range k.rows {
		if len(row) > 0 {
			order[next[k.rowBlock[source]]] = int32(source)
			next[k.rowBlock[source]]++
		}
	}
	// Blocks of few pairs for their size first: they free the most memory
	// while the packed keys are still small.
	blocks := make([]int, len(k.blocks))
	for b := range blocks {
		blocks[b] = b
	}
	slices.SortFunc(blocks, func(x, y int) int {
		return cmp.Compare(float64(pairs[x])/float64(len(k.blocks[x])), float64(pairs[y])/float64(len(k.blocks[y])))
	})
	for _, b := range blocks {
		block := k.blocks[b]
		for _, source := range order[starts[b]:starts[b+1]] {
			for w, word := range k.rows[source] {
				for ; word != 0; word &= word - 1 {
					target := uint64(w*64 + bits.TrailingZeros64(word))
					if err := k.columns[0].set(vecs[0], rows, uint64(source)); err != nil {
						return err
					}
					if err := k.columns[1].set(vecs[1], rows, target); err != nil {
						return err
					}
					if rows++; rows == hashmap.UnitLimit {
						if err := flush(); err != nil {
							return err
						}
					}
				}
			}
			k.rows[source] = nil
		}
		k.mp.Free(types.EncodeSlice(block))
		k.blocks[b] = nil
		k.words -= int64(len(block))
	}
	k.spare = nil
	if rows > 0 {
		return flush()
	}
	return nil
}

func (k *bitMatrix) size() int64 {
	if k.packed != nil {
		return k.packed.size()
	}
	return 8*k.words + k.overhead()
}

// release frees the buffers of the packed keys the pairs moved to; the matrix
// keeps none it could do without.
func (k *bitMatrix) release() bool {
	return k.packed != nil && k.packed.release()
}

func (k *bitMatrix) free() {
	k.freeMatrix()
	if k.packed != nil {
		k.packed.free()
		k.packed = nil
	}
}

func (k *bitMatrix) freeMatrix() {
	for _, block := range k.blocks {
		if block != nil {
			k.mp.Free(types.EncodeSlice(block))
		}
	}
	k.ctr.directories.ReleaseMetadata(colexec.AnalyticSliceBytes(k.rows) + colexec.AnalyticSliceBytes(k.rowBlock) +
		colexec.AnalyticSliceBytes(k.blocks))
	k.rows, k.rowBlock, k.blocks, k.spare, k.words = nil, nil, nil, nil, 0
	for c := range k.columns {
		k.columns[c].free(k.mp)
	}
}

// number returns the numbers of the values of rows start.. of vec, numbering
// the new ones. keep keeps their values.
func (c *numbering) number(vec *vector.Vector, start, n int) ([]uint64, error) {
	c.key[0] = vec
	c.next = c.table.GroupCount()
	values, notNull, err := c.iterator.Insert(start, n, c.key[:])
	c.key[0] = nil
	if err != nil {
		return nil, err
	}
	numbers := c.numbers[:n]
	for i, value := range values {
		// The value of a NULL row is not a number.
		numbers[i] = value * uint64(notNull[i])
	}
	return numbers, nil
}

// keep keeps the values of the numbers that the last unit, rows start.. of
// vec, added. There must be room for them below limit.
func (c *numbering) keep(vec *vector.Vector, start int, mp *mpool.MPool, limit uint64) error {
	count := c.table.GroupCount()
	if int(count)+1 > len(c.values) {
		data, err := mp.ReallocZero(types.EncodeSlice(c.values), 8*c.grown(int(count)+1, limit), true)
		if err != nil {
			return err
		}
		c.values = types.DecodeSlice[uint64](data)
	}
	// Within the unit, a new value gets the next number.
	for i, next := 0, c.next; next < count; i++ {
		if c.numbers[i] > next {
			next++
			c.values[next] = rawValue(vec, start+i)
		}
	}
	return nil
}

// grown is the length the values grow to for count numbers: at least twice
// as long, but not past limit.
func (c *numbering) grown(count int, limit uint64) int {
	return min(max(count, 2*len(c.values)), int(limit))
}

// growth is the bytes the values grow by to keep the numbers of the last unit.
func (c *numbering) growth(limit uint64) int64 {
	count := int(c.table.GroupCount()) + 1
	if count <= len(c.values) {
		return 0
	}
	return 8 * int64(c.grown(count, limit)-len(c.values))
}

// full reports whether n more values might not get a number below limit.
func (c *numbering) full(n int, limit uint64) bool {
	return c.table.GroupCount()+uint64(n) >= limit
}

// set writes the value numbered number at row of vec.
func (c *numbering) set(vec *vector.Vector, row int, number uint64) error {
	if number == 0 {
		return vec.TrySetNull(uint64(row))
	}
	value := c.values[number]
	switch vec.GetType().TypeSize() {
	case 1:
		vector.MustFixedColNoTypeCheck[uint8](vec)[row] = uint8(value)
	case 2:
		vector.MustFixedColNoTypeCheck[uint16](vec)[row] = uint16(value)
	case 4:
		vector.MustFixedColNoTypeCheck[uint32](vec)[row] = uint32(value)
	default:
		vector.MustFixedColNoTypeCheck[uint64](vec)[row] = value
	}
	return nil
}

func (c *numbering) free(mp *mpool.MPool) {
	if c.values != nil {
		mp.Free(types.EncodeSlice(c.values))
		c.values = nil
	}
	c.freeTable()
}

func (c *numbering) freeTable() {
	if c.iterator != nil {
		hashmap.IteratorClearOwner(c.iterator)
		c.iterator = nil
	}
	if c.table != nil {
		c.table.Free()
		c.table = nil
	}
}

// rawValue returns the bits of the value at row of vec.
func rawValue(vec *vector.Vector, row int) uint64 {
	if vec.IsConst() {
		row = 0
	}
	switch vec.GetType().TypeSize() {
	case 1:
		return uint64(vector.MustFixedColNoTypeCheck[uint8](vec)[row])
	case 2:
		return uint64(vector.MustFixedColNoTypeCheck[uint16](vec)[row])
	case 4:
		return uint64(vector.MustFixedColNoTypeCheck[uint32](vec)[row])
	default:
		return vector.MustFixedColNoTypeCheck[uint64](vec)[row]
	}
}
