// Copyright 2021 Matrix Origin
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

package compile

import (
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// Only integer columns enter the range probe. Keep the original width
// and signedness for comparisons and SQL literals.
type replaceRange struct {
	low, high int64
}

func (r *replaceRange) include(col vector.SQLColumn, row int64, cmp vector.SQLCompare) {
	if r.low < 0 || cmp(col, row, col, r.low) < 0 {
		r.low = row
	}
	if r.high < 0 || cmp(col, row, col, r.high) > 0 {
		r.high = row
	}
}

func (r replaceRange) predicate(name string, v *vector.Vector) string {
	value := func(row int64) string {
		return types.ValueText(*v.GetType(), vector.GetAny(v, int(row), false))
	}
	return name + " between " + value(r.low) + " and " + value(r.high)
}

// Guards run before the writer, checks after it. A nil plan means
// that this batch needs ordered replay.
type replaceBatchPlan struct {
	guards, checks []string
	offers         []replaceKeyState
	stored         string
	survivors      []int64
	omitted        uint64
	indirect       uint64
}

// One map per key, shared by the backward and forward passes. Only identical
// integer types compare here. Copy the fixed-width value, never a vector view.
type replaceInt [8]byte

func replaceValue(v *vector.Vector, row int) (value replaceInt) {
	copy(value[:], v.GetRawBytesAt(row))
	return
}

type replaceKeyState struct {
	owners   map[replaceInt]int
	values   replaceRange
	children []replaceRange
	missing  []string
}

func (refs *replaceReferences) canIndexOffers(rows *batch.Batch) bool {
	for _, key := range refs.batchKeys {
		if !rows.Vecs[key.pos].GetType().IsIntOrUint() {
			return false
		}
	}
	return len(refs.batchKeys) > 0
}

func (refs *replaceReferences) resolveBatch(rows *batch.Batch) (*replaceBatchPlan, error) {
	n, width := rows.RowCount(), len(refs.batchKeys)
	if n < 2 || !refs.canIndexOffers(rows) {
		return nil, nil
	}
	end := make([]int, n)
	states, err := refs.indexOffers(rows, end)
	if err != nil || states == nil {
		return nil, err
	}
	direct, cascaded, ok := refs.inputDeletes(rows, states, end)
	if !ok {
		return nil, nil
	}
	result := &replaceBatchPlan{}
	if cascaded > 0 {
		result.survivors = make([]int64, 0, n-direct-cascaded)
		for row, until := range end {
			if until == n*width {
				result.survivors = append(result.survivors, int64(row))
			}
		}
		// A direct conflict counts both insert and delete. A cascaded
		// row contributes only its insert.
		result.omitted = uint64(2*direct + cascaded)
	}
	refs.workspaceChecks(rows, states, direct > 0, result)
	return result, nil
}

// Deletion times are ordered by (input row, conflict key). The first later
// claimant deletes a row unless a cascade gets there first. A deleted row can
// never regain a key. After this pass owners contains each key's first offer.
func (refs *replaceReferences) indexOffers(rows *batch.Batch, end []int) ([]replaceKeyState, error) {
	n, width := rows.RowCount(), len(refs.batchKeys)
	for row := range end {
		end[row] = n * width
	}
	states := make([]replaceKeyState, width)
	for i, key := range refs.batchKeys {
		v := rows.Vecs[key.pos]
		cmp, err := vector.NewSQLCompare(*v.GetType(), false, false)
		if err != nil {
			return nil, err
		}
		s := &states[i]
		s.owners = make(map[replaceInt]int, n)
		s.values = replaceRange{-1, -1}
		col := vector.NewSQLColumn(v)
		for row := n - 1; row >= 0; row-- {
			if v.IsNull(uint64(row)) {
				continue
			}
			s.values.include(col, int64(row), cmp)
			value := replaceValue(v, row)
			if next, ok := s.owners[value]; ok {
				end[row] = min(end[row], next*width+i)
			}
			s.owners[value] = row
		}
		s.children = make([]replaceRange, len(key.children))
		for j, dep := range key.children {
			s.children[j] = replaceRange{-1, -1}
			if dep.input < 0 {
				continue
			}
			child := rows.Vecs[dep.input]
			if child.GetType().Oid != v.GetType().Oid {
				return nil, nil
			}
			values := vector.NewSQLColumn(child)
			for row := range n {
				if !child.IsNull(uint64(row)) {
					s.children[j].include(values, int64(row), cmp)
				}
			}
		}
	}
	return states, nil
}

// A live parent is this row or an earlier input. Its own lifetime is
// already known, so even a transitive cascade needs no recursive walk.
func (refs *replaceReferences) inputDeletes(rows *batch.Batch, states []replaceKeyState, end []int) (direct, cascaded int, ok bool) {
	n, width := rows.RowCount(), len(refs.batchKeys)
	forever := n * width
	for row := range n {
		before := end[row]
		for i, key := range refs.batchKeys {
			if len(key.children) == 0 {
				continue
			}
			s := &states[i]
			v := rows.Vecs[key.pos]
			if !v.IsNull(uint64(row)) {
				s.owners[replaceValue(v, row)] = row
			}
			for _, dep := range key.children {
				if dep.input < 0 {
					continue
				}
				child := rows.Vecs[dep.input]
				if child.IsNull(uint64(row)) {
					continue
				}
				value := replaceValue(child, row)
				parent, ok := s.owners[value]
				if !ok {
					// Never provided in this batch. Check the workspace once,
					// even if the referencing input will be displaced.
					s.missing = append(s.missing, types.ValueText(*child.GetType(), vector.GetAny(child, row, false)))
					s.owners[value] = -1
					continue
				}
				if parent < 0 {
					continue
				}
				if parent > row || end[parent] < (row+1)*width {
					return 0, 0, false
				}
				if end[parent] == forever || end[parent] > end[row] {
					continue
				}
				if !refs.cascadeOnly {
					// RESTRICT can fail and SET NULL can change a later key.
					return 0, 0, false
				}
				end[row] = end[parent]
			}
		}
		if end[row] < before {
			cascaded++
		} else if before != forever {
			direct++
		}
	}
	return direct, cascaded, true
}

// Input order says nothing about stored rows. A victim can be found through
// any key. Keep the ordinary writer's complete set of lookup keys unless the
// workspace proves that compacting the input cannot omit a stored deletion.
func (refs *replaceReferences) workspaceChecks(rows *batch.Batch, states []replaceKeyState, displaces bool, result *replaceBatchPlan) {
	var victims []string
	for i, key := range refs.batchKeys {
		if r := states[i].values; r.low >= 0 {
			victims = append(victims, r.predicate("v."+refs.column(key.pos), rows.Vecs[key.pos]))
		}
	}
	filter := strings.Join(victims, " or ")
	compact := len(result.survivors) > 0
	if compact {
		result.guards = append(result.guards, "select 1 from "+refs.target+" v where "+filter+" limit 1")
	}
	for i, key := range refs.batchKeys {
		s := &states[i]
		col := refs.column(key.pos)
		if len(s.missing) > 0 {
			result.checks = append(result.checks, fmt.Sprintf("select count(distinct %s) = %d from %s where %s in (%s)",
				col, len(s.missing), refs.target, col, strings.Join(s.missing, ",")))
		}
		parent := "v." + col
		for j, dep := range key.children {
			child := "c." + dep.column
			// A former orphan can acquire and lose its parent in the same
			// batch. A join to stored parents alone would miss that action.
			if displaces && s.values.low >= 0 {
				match := s.values.predicate(child, rows.Vecs[key.pos])
				if dep.orphanOnly {
					match += fmt.Sprintf(" and not exists (select 1 from %s v where %s = %s)", refs.target, parent, child)
				}
				result.guards = append(result.guards, "select 1 from "+dep.table+" c where "+match+" limit 1")
			}
			if compact || dep.orphanOnly || filter == "" {
				continue
			}
			// An external child can only block a stored victim here. A range
			// may span gaps between offered keys. Return candidate keys so
			// the existing ownership maps can reject these false positives.
			if !displaces && len(refs.keys) == 0 {
				result.offers = states
				result.guards = append(result.guards, fmt.Sprintf("select %s from %s v join %s c on %s = %s where (%s) limit %d",
					strings.Join(refs.keyProjection(refs.batchKeys), ","), refs.target, dep.table, parent, child, filter, rows.RowCount()+1))
				continue
			}
			referenced := child + " is not null"
			if bounds := s.children[j]; bounds.low >= 0 {
				referenced += " or " + bounds.predicate(parent, rows.Vecs[dep.input])
			}
			result.guards = append(result.guards, fmt.Sprintf("select 1 from %s v left join %s c on %s = %s where (%s) and (%s) limit 1",
				refs.target, dep.table, parent, child, filter, referenced))
		}
	}
	if refs.cascadeOnly && len(result.checks) == 0 && filter != "" {
		result.stored = refs.storedCascadeQuery(rows, states, victims)
	}
}

func (refs *replaceReferences) keyProjection(keys []replaceBatchKey) []string {
	columns := make([]string, len(keys))
	for i, key := range keys {
		columns[i] = "v." + refs.column(key.pos)
	}
	return columns
}

// A truncated query cannot establish independence. The input row count
// bounds the number of candidate rows examined for each edge.
func (plan *replaceBatchPlan) blocked(batches []*batch.Batch, remaining int) bool {
	for _, b := range batches {
		if b.RowCount() == 0 {
			continue
		}
		if len(plan.offers) == 0 || len(b.Vecs) != len(plan.offers) || b.RowCount() > remaining {
			return true
		}
		remaining -= b.RowCount()
		for i, key := range plan.offers {
			v := b.Vecs[i]
			for row := range b.RowCount() {
				if !v.IsNull(uint64(row)) {
					if _, hit := key.owners[replaceValue(v, row)]; hit {
						return true
					}
				}
			}
		}
	}
	return false
}

// A batch that replaces existing parents may also replace their children.
// The writer counts each stored match once. In input order a cascade can
// get there first, in which case the later key no longer counts a delete.
func (refs *replaceReferences) storedCascadeQuery(rows *batch.Batch, states []replaceKeyState, victims []string) string {
	columns := refs.keyProjection(refs.batchKeys)
	for i, key := range refs.batchKeys {
		for _, dep := range key.children {
			column := "v." + dep.column
			columns = append(columns, column)
			// Include possible orphans. They can acquire a parent when
			// its key is first offered and lose it again in this batch.
			if r := states[i].values; r.low >= 0 {
				victims = append(victims, r.predicate(column, rows.Vecs[key.pos]))
			}
		}
	}
	return fmt.Sprintf("select %s from %s v where %s limit %d",
		strings.Join(columns, ","), refs.target, strings.Join(victims, " or "), rows.RowCount()+1)
}

// Accept only a closed set of old rows. Each row must be hit by the
// writer and none may depend on an unobserved parent. Keys come first
// in the projection, followed by the children grouped by parent key.
func (refs *replaceReferences) storedCascades(rows *batch.Batch, survivors []int64, stored []*batch.Batch) (uint64, bool) {
	count := 0
	for _, b := range stored {
		count += b.RowCount()
	}
	if count == 0 || count > rows.RowCount() {
		return 0, false
	}
	owners := make([]map[replaceInt]int, len(refs.batchKeys))
	for i := range owners {
		owners[i] = make(map[replaceInt]int, count)
	}
	children := make([][]int, count)
	if !refs.indexStored(rows, stored, owners) || !refs.linkStored(rows, stored, owners, children) {
		return 0, false
	}

	covered, gone := make([]bool, count), make([]bool, count)
	var stack []int
	direct, next := 0, 0
	for row := range rows.RowCount() {
		sent := len(survivors) == 0
		if next < len(survivors) && survivors[next] == int64(row) {
			sent = true
			next++
		}
		for i, key := range refs.batchKeys {
			v := rows.Vecs[key.pos]
			if v.IsNull(uint64(row)) {
				continue
			}
			root, ok := owners[i][replaceValue(v, row)]
			if !ok {
				continue
			}
			if sent {
				covered[root] = true
			}
			if gone[root] {
				continue
			}
			direct++
			stack = append(stack, root)
			for len(stack) > 0 {
				id := stack[len(stack)-1]
				stack = stack[:len(stack)-1]
				if !gone[id] {
					gone[id] = true
					stack = append(stack, children[id]...)
				}
			}
		}
	}
	return uint64(count - direct), !slices.Contains(covered, false)
}

// Index the complete result before resolving any references. A child can
// precede its parent, even in a different result batch.
func (refs *replaceReferences) indexStored(rows *batch.Batch, stored []*batch.Batch, owners []map[replaceInt]int) bool {
	for i, key := range refs.batchKeys {
		offset := 0
		for _, b := range stored {
			v := b.Vecs[i]
			if v.GetType().Oid != rows.Vecs[key.pos].GetType().Oid {
				return false
			}
			for r := range b.RowCount() {
				if v.IsNull(uint64(r)) {
					continue
				}
				value := replaceValue(v, r)
				if _, exists := owners[i][value]; exists {
					return false
				}
				owners[i][value] = offset + r
			}
			offset += b.RowCount()
		}
	}
	return true
}

func (refs *replaceReferences) linkStored(rows *batch.Batch, stored []*batch.Batch, owners []map[replaceInt]int, children [][]int) bool {
	offset := 0
	for _, b := range stored {
		col := len(owners)
		for i, key := range refs.batchKeys {
			for range key.children {
				v := b.Vecs[col]
				col++
				if v.GetType().Oid != rows.Vecs[key.pos].GetType().Oid {
					return false
				}
				for r := range b.RowCount() {
					if v.IsNull(uint64(r)) {
						continue
					}
					parent, ok := owners[i][replaceValue(v, r)]
					if !ok {
						return false
					}
					children[parent] = append(children[parent], offset+r)
				}
			}
		}
		offset += b.RowCount()
	}
	return true
}
