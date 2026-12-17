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

// rotation puts one of mod buckets of the sequential roots under -race.
//
// The buckets are a fixed partition that depends only on the checked-in
// sources and cost profile, never on the seed: profiled roots are spread by
// longest-processing-time first (most expensive root into the lightest
// bucket), so every bucket carries about 1/mod of the profiled race cost and
// no bucket collects the few very expensive roots. A root missing from the
// profile has no cost to balance and goes to the bucket its name hashes to.
// The seed only chooses the bucket, so one seed (a pull request) always gets
// the same roots, whatever is rerun or pushed, and every seed pays about the
// same race cost. mod 0 selects nothing; mod 1 selects every root.
type rotation struct {
	mod     int
	seed    string
	profile string // optional PACKAGE<TAB>ROOT<TAB>MS file
}

func (r rotation) apply(module string, roots []rootClass) error {
	if r.mod <= 0 {
		return nil
	}
	costs := map[string]int64{}
	if r.profile != "" {
		var err error
		if costs, err = readProfile(r.profile); err != nil {
			return err
		}
	}
	type seqRoot struct {
		index int
		key   string // import path<TAB>root, the profile's key
		cost  int64
	}
	var profiled, unprofiled []seqRoot
	for i, root := range roots {
		if root.reason != "-" {
			continue
		}
		pkg := module
		if root.rel != "." {
			pkg += "/" + root.rel
		}
		key := pkg + "\t" + root.name
		if cost, ok := costs[key]; ok && cost > 0 {
			profiled = append(profiled, seqRoot{i, key, cost})
		} else {
			unprofiled = append(unprofiled, seqRoot{i, key, 0})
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
	bucket := make(map[int]int, len(profiled)+len(unprofiled))
	for _, root := range profiled {
		lightest := 0
		for b := 1; b < r.mod; b++ {
			if loads[b] < loads[lightest] {
				lightest = b
			}
		}
		loads[lightest] += root.cost
		bucket[root.index] = lightest
	}
	for _, root := range unprofiled {
		b := int(hash(root.key) % uint64(r.mod))
		counts[b]++
		bucket[root.index] = b
	}
	chosen := int(hash(r.seed) % uint64(r.mod))
	selected := 0
	for index, b := range bucket {
		if b == chosen {
			roots[index].reason = fmt.Sprintf("rotation bucket %d/%d", b, r.mod)
			selected++
		}
	}
	var total int64
	for _, load := range loads {
		total += load
	}
	fmt.Fprintf(os.Stderr, "racyroots: rotation seed %q selects bucket %d of %d: %d roots, profiled race cost %d s of %d s (%d unprofiled roots)\n",
		r.seed, chosen, r.mod, selected, loads[chosen]/1000, total/1000, counts[chosen])
	return nil
}

func hash(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64()
}

// readProfile reads PACKAGE<TAB>ROOT<TAB>MS[<TAB>...] lines; "#" starts a
// comment line.
func readProfile(path string) (map[string]int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	costs := map[string]int64{}
	sc := bufio.NewScanner(f)
	for line := 1; sc.Scan(); line++ {
		text := sc.Text()
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Split(text, "\t")
		if len(fields) < 3 {
			return nil, fmt.Errorf("%s:%d: want PACKAGE<TAB>ROOT<TAB>MS", path, line)
		}
		ms, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil || ms < 0 {
			return nil, fmt.Errorf("%s:%d: bad cost %q", path, line, fields[2])
		}
		costs[fields[0]+"\t"+fields[1]] = ms
	}
	return costs, sc.Err()
}
