// Copyright 2022 Matrix Origin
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

package task

import (
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var expiredTick = uint64(hakeeper.DefaultCNStoreTimeout / time.Second * hakeeper.DefaultTickPerSecond)

func getUUIDs(cnState *cnPool) map[string]struct{} {
	uuids := make(map[string]struct{}, len(cnState.freq))
	for uuid := range cnState.freq {
		uuids[uuid] = struct{}{}
	}
	return uuids
}

func TestSelectWorkingCNs(t *testing.T) {
	cases := []struct {
		infos       pb.CNState
		currentTick uint64
		expectedCN  map[string]struct{}
	}{
		{
			infos:       pb.CNState{},
			currentTick: 0,
			expectedCN:  map[string]struct{}{},
		},
		{
			infos:       pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {Tick: 0}}},
			currentTick: 0,
			expectedCN:  map[string]struct{}{"a": {}},
		},
		{
			infos: pb.CNState{Stores: map[string]pb.CNStoreInfo{
				"a": {Tick: 0},
				"b": {Tick: expiredTick}}},
			currentTick: expiredTick + 1,
			expectedCN:  map[string]struct{}{"b": {}},
		},
	}

	for _, c := range cases {
		cfg := hakeeper.Config{}
		cfg.Fill()
		pool := newCNPoolWithCNState(c.infos)
		working := pool.selectCNs(notExpired(cfg, c.currentTick))
		assert.Equal(t, c.expectedCN, getUUIDs(working))
	}
}

func TestContainsLabel(t *testing.T) {
	cases := []struct {
		infos      pb.CNState
		key, value string
		expectedCN map[string]struct{}
	}{
		{
			infos: pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}}},
			key:   "k1", value: "v1",
			expectedCN: map[string]struct{}{},
		},
		{
			infos: pb.CNState{Stores: map[string]pb.CNStoreInfo{
				"a": {Labels: map[string]metadata.LabelList{"k1": {Labels: []string{"v1"}}}},
			}},
			key: "k1", value: "v1",
			expectedCN: map[string]struct{}{"a": {}},
		},
		{
			infos: pb.CNState{
				Stores: map[string]pb.CNStoreInfo{
					"a": {
						Labels: map[string]metadata.LabelList{"k1": {Labels: []string{"v1", "v2"}}},
					},
					"b": {
						Labels: map[string]metadata.LabelList{"k1": {Labels: []string{"v1"}}},
					},
				},
			},
			key: "k1", value: "v1",
			expectedCN: map[string]struct{}{"a": {}, "b": {}},
		},
		{
			infos: pb.CNState{
				Stores: map[string]pb.CNStoreInfo{
					"a": {
						Labels: map[string]metadata.LabelList{"k1": {Labels: []string{"v1", "v2"}}},
					},
					"b": {
						Labels: map[string]metadata.LabelList{"k1": {Labels: []string{"v1"}}},
					},
				},
			},
			key: "k1", value: "v2",
			expectedCN: map[string]struct{}{"a": {}},
		},
		{
			infos: pb.CNState{
				Stores: map[string]pb.CNStoreInfo{
					"a": {
						Labels: map[string]metadata.LabelList{
							"k1": {Labels: []string{"v1"}},
						},
					},
				},
			},
			key: "k2", value: "v1",
			expectedCN: map[string]struct{}{},
		},
	}

	for _, c := range cases {
		cfg := hakeeper.Config{}
		cfg.Fill()
		pool := newCNPoolWithCNState(c.infos)
		working := pool.selectCNs(containsLabel(c.key, c.value))
		assert.Equal(t, c.expectedCN, getUUIDs(working))
	}
}

func TestWithResource(t *testing.T) {
	cases := []struct {
		infos      pb.CNState
		cpu, mem   uint64
		expectedCN map[string]struct{}
	}{
		{
			infos:      pb.CNState{Stores: map[string]pb.CNStoreInfo{"a": {}}},
			cpu:        1,
			expectedCN: map[string]struct{}{},
		},
		{
			infos: pb.CNState{Stores: map[string]pb.CNStoreInfo{
				"a": {Resource: pb.Resource{
					CPUTotal: 1,
					MemTotal: 100,
				}},
			}},
			cpu: 1, mem: 100,
			expectedCN: map[string]struct{}{"a": {}},
		},
		{
			infos: pb.CNState{
				Stores: map[string]pb.CNStoreInfo{
					"a": {Resource: pb.Resource{
						CPUTotal: 1,
						MemTotal: 100,
					}},
					"b": {
						Resource: pb.Resource{
							CPUTotal: 2,
							MemTotal: 200,
						},
					},
				},
			},
			cpu: 2, mem: 150,
			expectedCN: map[string]struct{}{"b": {}},
		},
	}

	for _, c := range cases {
		cfg := hakeeper.Config{}
		cfg.Fill()
		pool := newCNPoolWithCNState(c.infos)
		working := pool.selectCNs(withCPU(c.cpu), withMemory(c.mem))
		assert.Equal(t, c.expectedCN, getUUIDs(working))
	}
}

func TestContains(t *testing.T) {
	assert.True(t, contains([]string{"a"}, "a"))
	assert.False(t, contains([]string{"a"}, "b"))
}

func TestSelectCNsPreservesFrequency(t *testing.T) {
	matching := metadata.LabelList{Labels: []string{"etl"}}
	pool := newCNPoolWithCNState(pb.CNState{Stores: map[string]pb.CNStoreInfo{
		"a": {Labels: map[string]metadata.LabelList{"group": matching}},
		"b": {Labels: map[string]metadata.LabelList{"group": matching}},
		"c": {Labels: map[string]metadata.LabelList{
			"group": {Labels: []string{"other"}},
		}},
	}})
	storeA, ok := pool.getStore("a")
	assert.True(t, ok)
	storeB, ok := pool.getStore("b")
	assert.True(t, ok)
	pool.set(storeA, 3)
	pool.set(storeB, 1)

	selected := pool.selectCNs(containsLabel("group", "etl"))

	assert.Equal(t, uint32(3), selected.getFreq("a"))
	assert.Equal(t, uint32(1), selected.getFreq("b"))
	assert.False(t, selected.contains("c"))
	assert.Equal(t, "b", selected.min().uuid)
}

func TestComputeGroupTasks(t *testing.T) {
	labels := map[string]metadata.LabelList{"account": {Labels: []string{"acc1"}}}
	pool := newCNPool()
	pool.set(cnStore{"plain", pb.CNStoreInfo{}}, 0)
	pool.set(cnStore{"labelled", pb.CNStoreInfo{Labels: labels}}, 0)
	pool.set(cnStore{"own", pb.CNStoreInfo{ComputeGroup: "g", ComputeGroupAccount: "acc1"}}, 0)
	pool.set(cnStore{"other", pb.CNStoreInfo{ComputeGroup: "g", ComputeGroupAccount: "acc2", Labels: labels}}, 0)
	pool.set(cnStore{"shared", pb.CNStoreInfo{ComputeGroup: "s", Labels: labels}}, 0)

	want := func(taskLabels map[string]string, ids ...string) {
		rules := make([]rule, 0, 1+len(taskLabels))
		rules = append(rules, allowsTask(taskLabels))
		for k, v := range taskLabels {
			rules = append(rules, containsLabel(k, v))
		}
		got := getUUIDs(pool.selectCNs(rules...))
		require.Len(t, got, len(ids))
		for _, id := range ids {
			require.Contains(t, got, id)
		}
	}
	want(nil, "plain", "labelled")
	want(map[string]string{"account": "acc1"}, "labelled", "own")
	want(map[string]string{"account": "acc2"}, "other")
	want(map[string]string{"account": ""})
}
