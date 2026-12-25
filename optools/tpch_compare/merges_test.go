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
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

const mergeReply = `
msg: merge show status for table 272582-lineitem

auto merge for all: true, msg queue len: 0

table info: 272582-lineitem
	auto merge: true
	total data merge tasks: 1
	total tombstone merge tasks: 2
	last merge time: 1h42m0s ago
	next check due: 5m27s
	merge tasks in queue: 3

level 0 basic stats  : Count: 2, AvgSize: 49.71MiB, Tolerance: 3
`

func TestParseMergeState(t *testing.T) {
	got, err := parseMergeState(mergeReply)
	want := MergeState{Queued: 3, Merges: 3, LevelZero: 2, UntilCheck: 327 * time.Second, AutoEnabled: true}
	if err != nil || got != want {
		t.Fatalf("%+v, %v", got, err)
	}
	if _, err := parseMergeState("merge scheduler stopped"); err == nil {
		t.Fatal("accepted a reply without a merge state")
	}
}

func TestMergeWatch(t *testing.T) {
	start := time.Unix(1000, 0)
	check := func(s MergeState, at, due time.Duration) (time.Time, map[string]MergeState) {
		s.UntilCheck = due - at
		return start.Add(at), map[string]MergeState{"t": s}
	}
	var w mergeWatch
	for i, step := range []struct {
		state   MergeState
		at, due time.Duration
		done    bool
	}{
		{MergeState{LevelZero: 2}, 0, time.Minute, false},
		{MergeState{LevelZero: 2}, 2 * time.Minute, 5 * time.Minute, false},
		{MergeState{LevelZero: 2}, 90 * time.Minute, 180 * time.Minute, false}, // checked, but a lower limit still merges two objects
		{MergeState{LevelZero: 1, Queued: 1}, 5 * time.Minute, 5 * time.Minute, false},
		{MergeState{LevelZero: 1, Merges: 1}, 6 * time.Minute, 7 * time.Minute, false}, // merged; not checked since
		{MergeState{LevelZero: 1, Merges: 1}, 6*time.Minute + 30*time.Second, 7 * time.Minute, false},
		{MergeState{LevelZero: 1, Merges: 1}, 8 * time.Minute, 9 * time.Minute, true},
		{MergeState{LevelZero: 1, Merges: 1}, 8*time.Minute + time.Second, 9 * time.Minute, true},
		{MergeState{LevelZero: 1, Merges: 2}, 9 * time.Minute, 10 * time.Minute, false}, // another merge
	} {
		if got := w.observe(check(step.state, step.at, step.due)); got != step.done {
			t.Fatalf("step %d: got %t", i, got)
		}
	}
}

func TestProcessIOCountsReads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	const size = 1 << 20
	_, writeBefore, err := processIO(os.Getpid())
	if err != nil {
		t.Skip("process I/O counters are not available: ", err)
	}
	if _, err := f.Write(make([]byte, size)); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	readBefore, writeAfter, err := processIO(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	if writeAfter-writeBefore < size {
		t.Skip("the temporary directory is not on a disk")
	}
	if err := evictTree(filepath.Dir(path)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadFile(path); err != nil {
		t.Fatal(err)
	}
	if read, _, err := processIO(os.Getpid()); err != nil || read-readBefore < size {
		t.Fatalf("counted %d of %d bytes: %v", read-readBefore, size, err)
	}
}

func TestIncompleteDatasetRemoval(t *testing.T) {
	make := func(purpose string, complete bool) string {
		root := t.TempDir()
		if err := publishJSON(filepath.Join(root, "owner.json"), map[string]any{"purpose": purpose}); err != nil {
			t.Fatal(err)
		}
		if complete {
			if err := publishJSON(filepath.Join(root, "dataset.json"), 1); err != nil {
				t.Fatal(err)
			}
		}
		return root
	}
	for _, tc := range []struct {
		purpose          string
		complete, exists bool
		fails            bool
	}{{"tpch-compare dataset", false, false, false}, {"tpch-compare dataset", true, true, false}, {"other", false, true, true}} {
		root := make(tc.purpose, tc.complete)
		err := removeIncompleteDataset(root, os.Stderr)
		_, statErr := os.Stat(root)
		if (err != nil) != tc.fails || (statErr == nil) != tc.exists {
			t.Fatalf("%+v: %v, %v", tc, err, statErr)
		}
	}
	if err := removeIncompleteDataset(filepath.Join(t.TempDir(), "missing"), os.Stderr); err != nil {
		t.Fatal(err)
	}
}

func TestKeyOverlapAndGroups(t *testing.T) {
	for name, c := range map[string]struct {
		ranges [][2]int64
		share  float64
		groups [][]string
	}{
		"none":              {nil, 0, nil},
		"one key":           {[][2]int64{{5, 5}}, 0, nil},
		"shared boundaries": {[][2]int64{{20, 30}, {0, 10}, {10, 20}}, 0, nil},
		"gap":               {[][2]int64{{0, 10}, {90, 100}}, 0, nil},
		"half shared":       {[][2]int64{{0, 75}, {25, 100}}, 0.5, [][]string{{"0", "1"}}},
		"counted once":      {[][2]int64{{0, 100}, {1, 51}, {10, 40}}, 0.5, [][]string{{"0", "1", "2"}}},
		"one wide object":   {[][2]int64{{0, 100}, {10, 20}, {20, 30}, {100, 200}}, 0.1, [][]string{{"0", "1", "2"}}},
		"two places":        {[][2]int64{{0, 10}, {5, 10}, {10, 90}, {90, 100}, {95, 100}}, 0.1, [][]string{{"0", "1"}, {"3", "4"}}},
	} {
		var ranges []keyRange
		for i, r := range c.ranges {
			ranges = append(ranges, keyRange{strconv.Itoa(i), r[0], r[1]})
		}
		if got := overlapShare(ranges); math.Abs(got-c.share) > 1e-9 {
			t.Errorf("%s: share %v, want %v", name, got, c.share)
		}
		if got := overlapGroups(ranges); !reflect.DeepEqual(got, c.groups) {
			t.Errorf("%s: groups %v, want %v", name, got, c.groups)
		}
	}
}

func TestDecodeKey(t *testing.T) {
	for want, raw := range map[int64][]byte{
		258: {2, 1, 0, 0},
		-1:  {255, 255, 255, 255},
		1:   {1, 0, 0, 0, 0, 0, 0, 0},
	} {
		if got, err := decodeKey(raw); err != nil || got != want {
			t.Errorf("%v: got %d, %v", raw, got, err)
		}
	}
	if _, err := decodeKey([]byte("12")); err == nil {
		t.Error("accepted a bound of two bytes")
	}
}

func TestCheckKeyOverlap(t *testing.T) {
	if err := checkKeyOverlap(map[string]float64{"lineitem": 0.01, "customer": 0.7}); err != nil {
		t.Error(err)
	}
	if err := checkKeyOverlap(map[string]float64{"lineitem": 0.1}); err == nil || !strings.Contains(err.Error(), "10.0% of the key range of lineitem") {
		t.Error(err)
	}
}
