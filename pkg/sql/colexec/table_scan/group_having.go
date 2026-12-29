// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package table_scan

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// GroupHaving is the first HAVING condition of the aggregation directly above
// a scan that groups by the leading primary key column. The scan drops the rows
// of a group that is complete in one block and fails the condition; all other
// rows go up unchanged, and the aggregation and its filter stay as they are.
// It is read-only and shared by the parallel scans.
type GroupHaving struct {
	Key  int // column of the scan to group by
	Cond RunCondition
	// SendKeys passes the keys of dropped groups on, not only their number.
	SendKeys bool
}

const (
	// The step stays on while it drops at least three quarters of the rows.
	groupHavingMinDropQuarters = 3
	// It starts with a trial of this many rows.
	groupHavingTrialRows = 1024
	// After a trial or a batch that drops too little, the scan passes this many
	// batches without a look, then twice as many, and so on.
	groupHavingFirstPause = 16
	groupHavingMaxPause   = 256
	// groupHavingRuns is the number of groups looked at together.
	groupHavingRuns = 256

	// Small inputs use the scalar loop to avoid setting up the unrolled loop.
	minRunBlockRows = 128
)

type groupHavingState struct {
	keep    bitmap.Bitmap  // rows to keep, only allocated during applyGroupHaving
	keys    *vector.Vector // keys of the groups dropped from the last batch, until taken
	keyRoom int            // number of keys of the last batch
	groups  int64          // groups dropped and not taken yet, without SendKeys
	off     bool           // no memory for keep
	active  bool           // the last trial or batch dropped enough
	skip    int            // batches to pass without a look
	pause   int            // length of the last pause
	tested  int64
	dropped int64
}

// applyGroupHaving runs after every other filter of the scan: the rows left in
// the batch are the rows the aggregation gets.
func (tableScan *TableScan) applyGroupHaving(proc *process.Process) error {
	s := &tableScan.ctr.having
	s.freeKeys()
	if s.off {
		return nil
	}
	if r, ok := tableScan.Reader.(engine.KeyRunReader); !ok || !r.LastReadHasKeyRuns() {
		return nil
	}
	if s.skip > 0 {
		s.skip--
		return nil
	}
	bat, mp := tableScan.ctr.buf, tableScan.mp(proc)
	key, count := bat.Vecs[tableScan.GroupHaving.Key], bat.RowCount()
	cond := &tableScan.GroupHaving.Cond
	var arg *vector.Vector
	if cond.column >= 0 {
		arg = bat.Vecs[cond.column]
	}
	if count < 3 || !plainRows(key, count) || arg != nil && !plainRows(arg, count) {
		return nil
	}
	// The step holds no memory between batches, apart from the keys until the
	// parent has taken them: nothing else in the statement may run out of memory
	// because of it.
	defer s.keep.Free()
	if s.keep.MPool() != mp {
		s.keep.Init(mp)
	}
	if err := s.keep.InitWithSize(int64(count), mp); err != nil {
		// The statement can do without the step.
		s.off = true
		return nil
	}

	if !s.active {
		trial := min(count, groupHavingTrialRows)
		inner, dropped, _, ok := s.selectGroups(cond, key, arg, trial, nil)
		// Without a complete group in the trial only the batch can tell.
		if !ok || inner > 0 && tooFewDropped(dropped, inner) {
			s.tested += int64(trial)
			s.rest()
			return nil
		}
		s.keep.Clear()
	}
	s.tested += int64(count)
	var keysMP *mpool.MPool
	if tableScan.GroupHaving.SendKeys {
		keysMP = mp
	}
	_, dropped, groups, ok := s.selectGroups(cond, key, arg, count, keysMP)
	if !ok || tooFewDropped(dropped, count) {
		s.freeKeys()
		s.rest()
		return nil
	}
	s.active, s.pause = true, 0
	s.dropped += int64(dropped)
	if keysMP != nil {
		s.keyRoom = groups
	} else {
		s.groups += int64(groups)
	}
	// The vectors belong to the scan and shrink in place.
	return shrinkPopulatedVecsByMask(bat, &s.keep, mp)
}

// plainRows reports whether the vector has one value for each row.
func plainRows(vec *vector.Vector, count int) bool {
	return vec != nil && !vec.IsConst() && !vec.IsDict() && vec.Length() == count && !vec.GetNulls().Any()
}

func tooFewDropped(dropped, rows int) bool {
	return 4*dropped < groupHavingMinDropQuarters*rows
}

func (s *groupHavingState) rest() {
	s.active = false
	s.pause = min(max(2*s.pause, groupHavingFirstPause), groupHavingMaxPause)
	s.skip = s.pause
}

// selectGroups looks at the first count rows. It returns how many of them
// belong to groups that are complete in these rows (inner), and how many of
// those rows and groups fail the condition; s.keep gets all other rows. The
// groups of the first and the last row may continue elsewhere, so they always
// stay. With keysMP, s.keys gets the keys of the failing groups. It returns false
// if the keys are not in order, or if there is no memory for s.keys.
func (s *groupHavingState) selectGroups(cond *RunCondition, key, arg *vector.Vector, count int, keysMP *mpool.MPool) (inner, dropped, groups int, ok bool) {
	var (
		bounds [groupHavingRuns + 1]int32 // first row of each run, then the end of the last one
		pass   [groupHavingRuns]bool
	)
	if keysMP != nil {
		s.keys = vector.NewVec(*key.GetType(), keysMP)
	}
	for start := 0; start < count; {
		runs := findRuns(key, start, count, &bounds)
		if runs == 0 || !cond.check(arg, bounds[:runs+1], pass[:runs]) {
			return 0, 0, 0, false
		}
		inner += int(bounds[runs] - bounds[0])
		if start == 0 {
			inner -= int(bounds[1])
			pass[0] = true
		}
		if int(bounds[runs]) == count && (start != 0 || runs > 1) {
			inner -= count - int(bounds[runs-1])
			pass[runs-1] = true
		}
		failed := 0
		for run, ok := range pass[:runs] {
			if ok {
				s.keep.AddRange(uint64(bounds[run]), uint64(bounds[run+1]))
			} else {
				dropped += int(bounds[run+1] - bounds[run])
				failed++
			}
		}
		groups += failed
		if keysMP != nil && failed > 0 {
			if err := s.addKeys(key, bounds[:runs], pass[:runs], failed, keysMP); err != nil {
				s.off = true
				return 0, 0, 0, false
			}
		}
		start = int(bounds[runs])
	}
	return inner, dropped, groups, true
}

// addKeys appends the first key of each run that does not pass.
func (s *groupHavingState) addKeys(key *vector.Vector, first []int32, pass []bool, failed int, mp *mpool.MPool) error {
	n := s.keys.Length()
	room := failed
	if n == 0 {
		// Mostly the next batch has about as many: allocate once.
		room = max(failed, s.keyRoom+s.keyRoom/8)
	}
	if err := s.keys.PreExtend(room, mp); err != nil {
		return err
	}
	s.keys.SetLength(n + failed)
	switch key.GetType().TypeSize() {
	case 1:
		copyFailedKeys[uint8](s.keys, key, n, first, pass)
	case 2:
		copyFailedKeys[uint16](s.keys, key, n, first, pass)
	case 4:
		copyFailedKeys[uint32](s.keys, key, n, first, pass)
	default:
		copyFailedKeys[uint64](s.keys, key, n, first, pass)
	}
	return nil
}

func copyFailedKeys[T runValue](dst, src *vector.Vector, n int, first []int32, pass []bool) {
	to, from := vector.MustFixedColNoTypeCheck[T](dst), vector.MustFixedColNoTypeCheck[T](src)
	for run, row := range first {
		if !pass[run] {
			to[n] = from[row]
			n++
		}
	}
}

// Their callers look for these interfaces at run time.
var (
	_ colexec.SkippedGroupCounter = (*TableScan)(nil)
	_ colexec.SkippedGroupKeys    = (*TableScan)(nil)
)

// TakeSkippedGroups implements colexec.SkippedGroupCounter.
func (tableScan *TableScan) TakeSkippedGroups() int64 {
	groups := tableScan.ctr.having.groups
	tableScan.ctr.having.groups = 0
	return groups
}

// TakeSkippedGroupKeys implements colexec.SkippedGroupKeys.
func (tableScan *TableScan) TakeSkippedGroupKeys() *vector.Vector {
	keys := tableScan.ctr.having.keys
	tableScan.ctr.having.keys = nil
	return keys
}

func (s *groupHavingState) freeKeys() {
	if s.keys != nil {
		s.keys.Free(s.keys.MPool())
		s.keys = nil
	}
}

// findRuns finds the runs of equal keys from start on, as many as fit. It
// returns 0 if the keys are not in order.
func findRuns(key *vector.Vector, start, count int, bounds *[groupHavingRuns + 1]int32) int {
	switch key.GetType().Oid {
	case types.T_int8:
		return findKeyRuns[int8](key, start, count, bounds)
	case types.T_int16:
		return findKeyRuns[int16](key, start, count, bounds)
	case types.T_int32:
		return findKeyRuns[int32](key, start, count, bounds)
	case types.T_int64:
		return findKeyRuns[int64](key, start, count, bounds)
	case types.T_uint8:
		return findKeyRuns[uint8](key, start, count, bounds)
	case types.T_uint16:
		return findKeyRuns[uint16](key, start, count, bounds)
	case types.T_uint32:
		return findKeyRuns[uint32](key, start, count, bounds)
	case types.T_uint64:
		return findKeyRuns[uint64](key, start, count, bounds)
	}
	return 0
}

func findKeyRuns[T runValue](key *vector.Vector, start, count int, bounds *[groupHavingRuns + 1]int32) int {
	keys := vector.MustFixedColNoTypeCheck[T](key)[:count]
	last := keys[start]
	if start > 0 && last <= keys[start-1] {
		return 0
	}
	bounds[0] = int32(start)
	runs := 1
	i := start + 1
	if count-start >= minRunBlockRows {
		i, runs = compactRunStarts(keys, i, bounds[:], runs)
		if runs < 0 {
			return 0
		}
		if runs == len(bounds) {
			return groupHavingRuns
		}
		last = keys[i-1]
	}
	for ; i < len(keys); i++ {
		if k := keys[i]; k != last {
			if k < last {
				return 0
			}
			last = k
			bounds[runs] = int32(i)
			if runs == groupHavingRuns {
				return runs
			}
			runs++
		}
	}
	bounds[runs] = int32(count)
	return runs
}

// compactRunStarts handles eight comparisons while even eight new runs fit.
// A repeat overwrites the next unused slot. Only a change advances that
// slot. Check every pair for a decrease, including equal-ended stretches.
func compactRunStarts[T runValue, I int32 | int](keys []T, i int, out []I, n int) (int, int) {
	for i+8 <= len(keys) && n <= len(out)-8 {
		v := keys[i-1 : i+8]
		last := v[0]
		a, b, c, d := v[1], v[2], v[3], v[4]
		e, f, g, h := v[5], v[6], v[7], v[8]
		// If the endpoints match, verify all eight values are equal
		// before skipping the stores. Equal endpoints alone can hide a dip.
		if h == last && ((a^b)|(c^d)|(e^f)|(g^h)|(b^d)|(f^h)|(d^h)) == 0 {
			i += 8
			continue
		}
		if a < last || b < a || c < b || d < c || e < d || f < e || g < f || h < g {
			return i, -1
		}
		out[n] = I(i)
		if a != last {
			n++
		}
		out[n] = I(i + 1)
		if b != a {
			n++
		}
		out[n] = I(i + 2)
		if c != b {
			n++
		}
		out[n] = I(i + 3)
		if d != c {
			n++
		}
		out[n] = I(i + 4)
		if e != d {
			n++
		}
		out[n] = I(i + 5)
		if f != e {
			n++
		}
		out[n] = I(i + 6)
		if g != f {
			n++
		}
		out[n] = I(i + 7)
		if h != g {
			n++
		}
		i += 8
	}
	return i, n
}

// resetGroupHaving ends one execution.
func (tableScan *TableScan) resetGroupHaving() {
	s := &tableScan.ctr.having
	if s.tested > 0 && tableScan.OpAnalyzer != nil {
		stats := tableScan.OpAnalyzer.GetOpStats()
		stats.AddExtraStat("ScanHavingTestedRows", s.tested)
		stats.AddExtraStat("ScanHavingDroppedRows", s.dropped)
	}
	s.off, s.active, s.skip, s.pause, s.tested, s.dropped = false, false, 0, 0, 0, 0
	s.keyRoom, s.groups = 0, 0
	s.freeKeys()
}
