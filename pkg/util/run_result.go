// Copyright 2023 Matrix Origin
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

package util

type RunResult struct {
	AffectRows uint64
	// Update counts are independent of the client's CLIENT_FOUND_ROWS mode.
	Update *UpdateRows
	ODKU   *ODKUResult
}

type UpdateRows struct {
	Matched, Changed uint64
}

// SetUpdateRows selects the wire and ROW_COUNT() value while retaining both
// counts for the OK packet. The writer reports matches, including no-ops.
func (r *RunResult) SetUpdateRows(matched, changed uint64, foundRows bool) {
	r.Update = &UpdateRows{Matched: matched, Changed: changed}
	r.AffectRows = changed
	if foundRows {
		r.AffectRows = matched
	}
}

// ODKURows describes the logical actions accepted by the ordered arbiter.
// Repeated inputs are counted even when they share a final physical write.
type ODKURows struct {
	Records, Changed, Unchanged uint64
}

func (r ODKURows) Affected(foundRows bool) uint64 {
	affected := r.Records + r.Changed
	if !foundRows {
		affected -= r.Unchanged
	}
	return affected
}

type ODKUResult struct {
	Rows      ODKURows
	FoundRows bool
}

func (r *RunResult) SetODKURows(rows ODKURows, foundRows bool) {
	r.ODKU = &ODKUResult{Rows: rows, FoundRows: foundRows}
	r.AffectRows = rows.Affected(foundRows)
}
