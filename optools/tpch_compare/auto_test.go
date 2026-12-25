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
	"reflect"
	"testing"
)

func TestPickCPUs(t *testing.T) {
	cores := func(n, threads int, speed func(int) int) (out []coreInfo) {
		for i := range n {
			c := coreInfo{cpu: i, speed: speed(i)}
			for k := range threads {
				c.siblings = append(c.siblings, i+k*n)
			}
			out = append(out, c)
		}
		return out
	}
	for _, tc := range []struct {
		name            string
		cores           []coreInfo
		app, controller string
	}{
		{"arm big and little", cores(20, 1, func(i int) int { return map[bool]int{true: 3900, false: 2808}[i%10 >= 5] }), "5,6,7,8,9,15,16,17,18,19", "0,1,2,3,4,10,11,12,13,14"},
		{"x86 with SMT", cores(16, 2, func(int) int { return 5700 }), "2,3,4,5,6,7,8,9,10,11,12,13,14,15", "0,1"},
		{"x86 performance and efficiency cores", cores(12, 1, func(i int) int { return map[bool]int{true: 5400, false: 4200}[i < 8] }), "0,1,2,3,4,5,6,7", "8,9,10,11"},
		{"virtual machine without speeds", cores(4, 1, func(int) int { return 0 }), "1,2,3", "0"},
	} {
		app, controller, err := pickCPUs(tc.cores)
		if err != nil || cpuSet(app) != tc.app || cpuSet(controller) != tc.controller {
			t.Fatalf("%s: %v %v %v", tc.name, app, controller, err)
		}
	}
	if app, _, err := pickCPUs(cores(192, 2, func(int) int { return 1 })); err != nil || len(app) != 168 {
		t.Fatal(app, err)
	}
	if _, _, err := pickCPUs(cores(1, 2, func(int) int { return 1 })); err == nil {
		t.Fatal("accepted one core")
	}
	if got := controllerFor([]int{0, 5}, cores(4, 2, func(int) int { return 1 })); !reflect.DeepEqual(got, []int{2, 3}) {
		t.Fatal("controller shares a core with the engines", got)
	}
}

func TestAutoCampaign(t *testing.T) {
	cores := []coreInfo{{0, []int{0, 4}, 1}, {1, []int{1, 5}, 1}, {2, []int{2, 6}, 1}, {3, []int{3, 7}, 1}}
	o := AutoOptions{Work: "/work", Scale: "100", MOSource: "/mo", MOBinary: "/mo/mo-service", Passes: 5, MergeWait: 60, MOBuild: "make build", PortBase: 34000}
	for _, tc := range []struct{ host, memory int64 }{{24, 15}, {61, 46}, {121, 100}, {512, 100}} {
		c, err := autoCampaign(o, cores, tc.host<<30)
		if err != nil {
			t.Fatal(err)
		}
		c.Root, c.MORevision = "/work/campaigns/x", "head"
		if err := c.validate(); err != nil || c.MemoryBytes != tc.memory<<30 {
			t.Fatalf("%d GiB host: %d, %v", tc.host, c.MemoryBytes>>30, err)
		}
	}
	if _, err := autoCampaign(o, cores, 12<<30); err == nil {
		t.Fatal("accepted a host without enough memory")
	}
	o.CPUs = "1-2"
	if c, err := autoCampaign(o, cores, 121<<30); err != nil || cpuSet(c.CPUs) != "1,2" || cpuSet(c.ControllerCPUs) != "0,3" {
		t.Fatal(c.CPUs, c.ControllerCPUs, err)
	}
}
