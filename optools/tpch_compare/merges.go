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

package main

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// MergeState is what MO's merge scheduler reports about one table.
type MergeState struct {
	Queued      int           `json:"queued"`
	Merges      int           `json:"merges"` // data and tombstone tasks since MO started
	LevelZero   int           `json:"level_zero_objects"`
	UntilCheck  time.Duration `json:"until_check_ns"`
	AutoEnabled bool          `json:"automatic"`
}

var mergeFields = map[string]*regexp.Regexp{
	"queued":     regexp.MustCompile(`merge tasks in queue: (\d+)`),
	"data":       regexp.MustCompile(`total data merge tasks: (\d+)`),
	"tombstone":  regexp.MustCompile(`total tombstone merge tasks: (\d+)`),
	"level zero": regexp.MustCompile(`level 0 basic stats\s*: Count: (\d+)`),
	"check":      regexp.MustCompile(`next check due: ([^\s\\]+)`),
	"automatic":  regexp.MustCompile(`auto merge for all: (true|false)`),
}

func parseMergeState(reply string) (s MergeState, err error) {
	value := func(name string) string {
		m := mergeFields[name].FindStringSubmatch(reply)
		if m == nil {
			err = fmt.Errorf("MO's merge status lacks %q", name)
			return "0"
		}
		return m[1]
	}
	number := func(name string) int {
		n, _ := strconv.Atoi(value(name))
		return n
	}
	s = MergeState{Queued: number("queued"), Merges: number("data") + number("tombstone"), LevelZero: number("level zero"), AutoEnabled: value("automatic") == "true"}
	due, parseErr := time.ParseDuration(value("check"))
	if err == nil {
		err = parseErr
	}
	s.UntilCheck = due
	return s, err
}

func mergeStates(ctx context.Context, conn *sql.Conn, database string, tables []Table) (map[string]MergeState, error) {
	out := map[string]MergeState{}
	for _, t := range tables {
		var reply string
		if err := conn.QueryRowContext(ctx, fmt.Sprintf("SELECT mo_ctl('dn', 'inspect', 'merge show -t %s.%s')", database, t.Name)).Scan(&reply); err != nil {
			return nil, fmt.Errorf("merge status of %s: %w", t.Name, err)
		}
		s, err := parseMergeState(strings.ReplaceAll(reply, `\n`, "\n"))
		if err != nil {
			return nil, fmt.Errorf("merge status of %s: %w", t.Name, err)
		}
		out[t.Name] = s
	}
	return out, nil
}

// mergeWatch decides when a table has no merges left. MO merges level 0 when it has
// more objects than a limit, which falls from 32 to 1 during the hour after the last
// merge. The status shows a different last merge than the scheduler uses, so it
// cannot tell where that limit is. A table is finished when level 0 has at most one
// object, which no limit merges, and MO then checked it without creating a task.
type mergeWatch struct {
	key  map[string][2]int
	due  map[string]time.Time
	done map[string]bool
}

func (w *mergeWatch) observe(now time.Time, states map[string]MergeState) bool {
	if w.key == nil {
		w.key, w.due, w.done = map[string][2]int{}, map[string]time.Time{}, map[string]bool{}
	}
	all := true
	for table, s := range states {
		key, due := [2]int{s.Merges, s.LevelZero}, now.Add(s.UntilCheck)
		ready := s.Queued == 0 && s.LevelZero <= 1
		switch {
		case !ready || w.key[table] != key || w.due[table].IsZero():
			w.done[table] = false
			w.due[table] = time.Time{}
			if ready {
				w.due[table] = due
			}
		case due.After(w.due[table].Add(5 * time.Second)):
			w.done[table] = true
		}
		w.key[table] = key
		all = all && w.done[table]
	}
	return all
}

// awaitMerges returns whether all merges finished within the limit. It applies the
// final level 0 limit at once instead of waiting an hour for MO to reach it.
func awaitMerges(ctx context.Context, conn *sql.Conn, database string, tables []Table, limit time.Duration) (bool, error) {
	var watch mergeWatch
	for end := time.Now().Add(limit); ; {
		states, err := mergeStates(ctx, conn, database, tables)
		if err != nil {
			return false, err
		}
		if watch.observe(time.Now(), states) {
			return true, nil
		}
		if time.Now().After(end) {
			return false, nil
		}
		for _, t := range tables {
			if s := states[t.Name]; s.Queued > 0 || s.LevelZero <= 1 {
				continue
			}
			if _, err := conn.ExecContext(ctx, fmt.Sprintf("SELECT mo_ctl('dn', 'inspect', 'merge trigger --kind l0 --l0-oneshot -t %s.%s')", database, t.Name)); err != nil {
				return false, fmt.Errorf("merge level 0 of %s: %w", t.Name, err)
			}
		}
		select {
		case <-time.After(10 * time.Second):
		case <-ctx.Done():
			return false, context.Cause(ctx)
		}
	}
}

// maxKeyOverlap is the largest share of the key range that may lie in more than one
// object, for the tables in clusteredTables.
const maxKeyOverlap = 0.01

// clusteredTables names the tables whose overlap is known to slow a query. With 10% of
// lineitem's key range in overlapping objects, Q18 took twice as long at SF100: MO
// could no longer drop most orders during the scan (matrixone issue 36199).
var clusteredTables = map[string]string{"lineitem": "Q18"}

// maxRepairs bounds how often one table is merged again.
const maxRepairs = 3

// keyRange is the first and last value of the leading key column in one object.
type keyRange struct {
	object    string
	low, high int64
}

func sortedRanges(ranges []keyRange) []keyRange {
	sorted := slices.Clone(ranges)
	slices.SortFunc(sorted, func(a, b keyRange) int { return cmp.Compare(a.low, b.low) })
	return sorted
}

// overlapShare returns how much of the key range covered by the objects lies in more
// than one of them. Neighbors that share only their boundary key do not count, because
// the lines of one order can continue in the next object.
func overlapShare(ranges []keyRange) float64 {
	var covered, shared int64
	var once, twice int64 // ends of the range covered so far, and covered twice
	for i, r := range sortedRanges(ranges) {
		if i == 0 {
			covered, once, twice = r.high-r.low, r.high, r.low
			continue
		}
		covered += max(0, r.high-max(r.low, once))
		if end := min(r.high, once); end > max(r.low, twice) {
			shared += end - max(r.low, twice)
			twice = end
		}
		once = max(once, r.high)
	}
	if covered == 0 {
		return 0
	}
	return float64(shared) / float64(covered)
}

// overlapGroups returns the names of the objects to merge with each other, so that no
// two objects overlap by more than a boundary key.
func overlapGroups(ranges []keyRange) (groups [][]string) {
	var group []string
	var reach int64
	flush := func() {
		if len(group) > 1 {
			groups = append(groups, group)
		}
	}
	for i, r := range sortedRanges(ranges) {
		if i > 0 && r.low < reach {
			group, reach = append(group, r.object), max(reach, r.high)
			continue
		}
		flush()
		group, reach = []string{r.object}, r.high
	}
	flush()
	return groups
}

// keyOverlaps measures every table by the first column of its primary key.
func keyOverlaps(ctx context.Context, conn *sql.Conn, database string, tables []Table) (map[string]float64, error) {
	out := map[string]float64{}
	for _, t := range tables {
		ranges, err := keyRanges(ctx, conn, database, t)
		if err != nil {
			return nil, err
		}
		out[t.Name] = overlapShare(ranges)
	}
	return out, nil
}

func keyRanges(ctx context.Context, conn *sql.Conn, database string, t Table) (ranges []keyRange, retErr error) {
	defer func() {
		if retErr != nil {
			retErr = fmt.Errorf("key ranges of %s: %w", t.Name, retErr)
		}
	}()
	rows, err := conn.QueryContext(ctx, fmt.Sprintf("SELECT object_name, `min`, `max` FROM metadata_scan('%s.%s', '%s') g", database, t.Name, t.Columns[t.Key[0]].Name))
	if err != nil {
		return nil, err
	}
	defer func() { retErr = errors.Join(retErr, rows.Close()) }()
	for rows.Next() {
		var r keyRange
		var low, high []byte
		if err := rows.Scan(&r.object, &low, &high); err != nil {
			return nil, err
		}
		if r.low, err = decodeKey(low); err != nil {
			return nil, err
		}
		if r.high, err = decodeKey(high); err != nil {
			return nil, err
		}
		ranges = append(ranges, r)
	}
	return ranges, rows.Err()
}

// decodeKey reads an INT or BIGINT bound as MO stores it.
func decodeKey(raw []byte) (int64, error) {
	switch len(raw) {
	case 4:
		return int64(int32(binary.LittleEndian.Uint32(raw))), nil
	case 8:
		return int64(binary.LittleEndian.Uint64(raw)), nil
	}
	return 0, fmt.Errorf("unexpected key bound of %d bytes", len(raw))
}

// checkKeyOverlap refuses data whose layout is known to slow a query.
func checkKeyOverlap(overlaps map[string]float64) error {
	var err error
	for table, query := range clusteredTables {
		if share := overlaps[table]; share > maxKeyOverlap {
			err = errors.Join(err, fmt.Errorf("MO's merges left %.1f%% of the key range of %s in overlapping objects (at most %.0f%% is accepted), which slows %s; see matrixone issue 36199", 100*share, table, 100*maxKeyOverlap, query))
		}
	}
	return err
}

// repairKeyOverlap merges the overlapping objects of the tables that checkKeyOverlap
// refuses. It returns the shares now, and those before the repair if there was one.
func repairKeyOverlap(ctx context.Context, conn *sql.Conn, database string, tables []Table, limit time.Duration) (now, before map[string]float64, err error) {
	for attempt := 0; ; attempt++ {
		if now, err = keyOverlaps(ctx, conn, database, tables); err != nil {
			return now, before, err
		}
		refused := checkKeyOverlap(now)
		if refused == nil {
			return now, before, nil
		}
		if before == nil {
			before = now
		}
		if attempt == maxRepairs {
			return now, before, fmt.Errorf("%d repairs did not help: %w", attempt, refused)
		}
		for _, t := range tables {
			if clusteredTables[t.Name] == "" || now[t.Name] <= maxKeyOverlap {
				continue
			}
			ranges, err := keyRanges(ctx, conn, database, t)
			if err != nil {
				return now, before, err
			}
			for _, group := range overlapGroups(ranges) {
				if _, err := conn.ExecContext(ctx, fmt.Sprintf("SELECT mo_ctl('dn', 'inspect', 'merge trigger --kind objects --objects-level 1 --objects %s -t %s.%s')", strings.Join(group, ","), database, t.Name)); err != nil {
					return now, before, fmt.Errorf("merge overlapping objects of %s: %w", t.Name, err)
				}
			}
		}
		finished, err := awaitMerges(ctx, conn, database, tables, limit)
		if err != nil {
			return now, before, err
		}
		if !finished {
			return now, before, fmt.Errorf("the repair did not finish within %s: %w", limit, refused)
		}
	}
}
