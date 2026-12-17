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

package main

import (
	"bufio"
	"fmt"
	"hash/fnv"
	"os"
	"sort"
	"strconv"
	"strings"
)

// rotation puts one of mod buckets of the units (roots, or whole packages)
// under -race.
//
// The buckets are a fixed partition that depends only on the checked-in
// sources and cost profiles, never on the seed: profiled units are spread by
// longest-processing-time first (most expensive unit into the lightest
// bucket), so every bucket carries about 1/mod of the profiled race cost and
// no bucket collects the few very expensive units. A unit missing from the
// profiles has no cost to balance and goes to the bucket its key hashes to.
// The seed only chooses the bucket, so one seed (a pull request) always gets
// the same roots, whatever is rerun or pushed, and every seed pays about the
// same race cost. mod 0 selects nothing; mod 1 selects every root.
type rotation struct {
	mod      int
	seed     string
	profiles []string // optional cost files, see readProfile
}

// apply sets the reason of every unit in the selected bucket. A unit's key is
// its profile key: IMPORTPATH<TAB>ROOT for a root, IMPORTPATH for a package.
func (r rotation) apply(units []rootClass) error {
	if r.mod <= 0 {
		return nil
	}
	costs := map[string]int64{}
	for _, path := range r.profiles {
		if err := readProfile(path, costs); err != nil {
			return err
		}
	}
	type bucketUnit struct {
		index int
		key   string
		cost  int64
	}
	var profiled, unprofiled []bucketUnit
	for i, unit := range units {
		if cost, ok := costs[unit.key]; ok && cost > 0 {
			profiled = append(profiled, bucketUnit{i, unit.key, cost})
		} else {
			unprofiled = append(unprofiled, bucketUnit{i, unit.key, 0})
		}
	}
	sort.Slice(profiled, func(a, b int) bool {
		if profiled[a].cost != profiled[b].cost {
			return profiled[a].cost > profiled[b].cost
		}
		return profiled[a].key < profiled[b].key
	})
	loads := make([]int64, r.mod)
	counts := make([]int, r.mod)
	bucket := make(map[int]int, len(units))
	for _, unit := range profiled {
		lightest := 0
		for b := 1; b < r.mod; b++ {
			if loads[b] < loads[lightest] {
				lightest = b
			}
		}
		loads[lightest] += unit.cost
		bucket[unit.index] = lightest
	}
	for _, unit := range unprofiled {
		b := int(hash(unit.key) % uint64(r.mod))
		counts[b]++
		bucket[unit.index] = b
	}
	chosen := int(hash(r.seed) % uint64(r.mod))
	selected := 0
	for index, b := range bucket {
		if b == chosen {
			units[index].reason = fmt.Sprintf("rotation bucket %d/%d", b, r.mod)
			selected++
		}
	}
	var total int64
	for _, load := range loads {
		total += load
	}
	fmt.Fprintf(os.Stderr, "racyroots: rotation seed %q selects bucket %d of %d: %d of %d units, profiled race cost %d s of %d s (%d unprofiled)\n",
		r.seed, chosen, r.mod, selected, len(units), loads[chosen]/1000, total/1000, counts[chosen])
	return nil
}

func hash(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64()
}

// readProfile adds the costs of path to costs. A line is
// IMPORTPATH<TAB>MS (a package, as in ut_light_cost_profile.tsv) or
// IMPORTPATH<TAB>ROOT<TAB>MS[<TAB>...] (a root, as in
// ut_race_cost_profile.tsv); "#" starts a comment line.
func readProfile(path string, costs map[string]int64) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for line := 1; sc.Scan(); line++ {
		text := sc.Text()
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Split(text, "\t")
		key, cost := "", ""
		switch {
		case len(fields) == 2:
			key, cost = fields[0], fields[1]
		case len(fields) >= 3:
			key, cost = fields[0]+"\t"+fields[1], fields[2]
		default:
			return fmt.Errorf("%s:%d: want PACKAGE<TAB>MS or PACKAGE<TAB>ROOT<TAB>MS", path, line)
		}
		ms, err := strconv.ParseInt(cost, 10, 64)
		if err != nil || ms < 0 {
			return fmt.Errorf("%s:%d: bad cost %q", path, line, cost)
		}
		costs[key] = ms
	}
	return sc.Err()
}
