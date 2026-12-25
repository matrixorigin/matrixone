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
	"slices"
	"testing"
)

func TestCampaignLimits(t *testing.T) {
	valid := campaignFixture(t.TempDir())
	for _, tc := range []struct {
		name   string
		mutate func(*Campaign)
		ok     bool
	}{
		{"32 GiB budget", func(*Campaign) {}, true},
		{"ten CPUs", func(c *Campaign) {
			c.CPUs, c.ControllerCPUs = []int{5, 6, 7, 8, 9, 15, 16, 17, 18, 19}, []int{0, 1}
		}, true},
		{"one CPU", func(c *Campaign) { c.CPUs = c.CPUs[:1] }, true},
		{"no CPUs", func(c *Campaign) { c.CPUs = nil }, false},
		{"large host", func(c *Campaign) { c.MemoryBytes = 500 << 30 }, true},
		{"below the minimum", func(c *Campaign) { c.MemoryBytes = 3 << 30 }, false},
		{"budget not whole GiB", func(c *Campaign) { c.MemoryBytes = 64<<30 + 1 }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := valid
			tc.mutate(&c)
			if err := c.validate(); (err == nil) != tc.ok {
				t.Fatal(err)
			}
		})
	}
}

func TestScheduleStaysWithinLimits(t *testing.T) {
	for _, tc := range []struct {
		cpus         int
		memory       int64
		steps        []int
		memoryBudget []int64
	}{
		{1, 4, nil, nil},
		{2, 16, []int{1}, []int64{8}},
		{5, 32, []int{1, 2, 4}, []int64{8, 16}},
		{10, 100, []int{1, 2, 4}, []int64{8, 16, 32}},
	} {
		var steps []int
		var budgets []int64
		for _, trial := range schedule(Campaign{Mode: "full", MemoryBytes: tc.memory << 30, CPUs: make([]int, tc.cpus)}) {
			if trial.Cores > tc.cpus || trial.MemoryBytes > tc.memory<<30 {
				t.Fatal("trial exceeds the campaign", trial)
			}
			if trial.Experiment == "cpu" && !slices.Contains(steps, trial.Cores) {
				steps = append(steps, trial.Cores)
			}
			if trial.Experiment == "memory" && !slices.Contains(budgets, trial.MemoryBytes>>30) {
				budgets = append(budgets, trial.MemoryBytes>>30)
			}
		}
		slices.Sort(steps)
		slices.Sort(budgets)
		if !slices.Equal(steps, tc.steps) || !slices.Equal(budgets, tc.memoryBudget) {
			t.Fatal(tc, steps, budgets)
		}
	}
}
