// Copyright 2021 - 2023 Matrix Origin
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

package proxy

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/logservice"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

// Observe the cluster's existing serialized refresh. Embedding the full client
// preserves label operations. Login and transfer never issue a metrics RPC.
type resourceClient struct {
	logservice.ProxyHAKeeperClient
	latest atomic.Pointer[resourceSnapshot]
}

const resourceTTL = 30 * time.Second

type resourceSnapshot map[string]resourceSample
type resourceSample struct {
	tick        uint64
	generation  int64
	advanced    time.Time
	cpu, memory pressure
}

type pressure uint8

const (
	unknownPressure pressure = iota
	lowPressure
	mediumPressure
	highPressure
	sustainedPressure
)

// Require two advancing high samples. Retain the high state until usage
// falls to 80%. CPUAvailable is rounded to whole cores by current CNs.
func nextPressure(total, available float64, prev pressure) pressure {
	if !(total > 0 && available >= 0 && available <= total) {
		return unknownPressure
	}
	if available >= total*.20 {
		return lowPressure
	}
	if prev == sustainedPressure {
		return sustainedPressure
	}
	if available <= total*.10 {
		if prev == highPressure {
			return sustainedPressure
		}
		return highPressure
	}
	return mediumPressure
}

func (c *resourceClient) GetClusterDetails(ctx context.Context) (pb.ClusterDetails, error) {
	before := c.latest.Load()
	start := time.Now()
	d, err := c.ProxyHAKeeperClient.GetClusterDetails(ctx)
	if err == nil {
		var prev resourceSnapshot
		if before != nil {
			prev = *before
		}
		next := prev.refresh(d.CNStores, start)
		c.latest.CompareAndSwap(before, &next)
	}
	return d, err
}

func (s resourceSnapshot) refresh(stores []pb.CNStore, now time.Time) resourceSnapshot {
	next := make(resourceSnapshot, len(stores))
	for i := range stores {
		cn := &stores[i]
		if cn.State != pb.NormalState || cn.Tick == 0 {
			continue
		}
		prev, ok := s[cn.UUID]
		v := resourceSample{tick: cn.Tick, generation: cn.UpTime}
		// Tick is a logical heartbeat clock, not a wall time. A repeated
		// ClusterDetails response must never renew an old observation.
		if ok && prev.generation == v.generation && v.tick >= prev.tick {
			if v.tick == prev.tick {
				next[cn.UUID] = prev
				continue
			}
			if now.Sub(prev.advanced) >= resourceTTL {
				prev = resourceSample{}
			}
			r := cn.Resource
			v.advanced = now
			v.cpu = nextPressure(float64(r.CPUTotal), r.CPUAvailable, prev.cpu)
			if r.MemAvailable <= r.MemTotal {
				v.memory = nextPressure(float64(r.MemTotal), float64(r.MemAvailable), prev.memory)
			}
		}
		next[cn.UUID] = v
	}
	return next
}

func (c *resourceClient) snapshot() resourceSnapshot {
	if c != nil {
		if v := c.latest.Load(); v != nil {
			return *v
		}
	}
	return nil
}

func (s resourceSnapshot) sample(id string, now time.Time) resourceSample {
	v := s[id]
	if v.advanced.IsZero() || now.Sub(v.advanced) >= resourceTTL {
		return resourceSample{}
	}
	return v
}

func (v resourceSample) hot() bool {
	return v.cpu == sustainedPressure || v.memory == sustainedPressure
}

// Only prefer a demonstrably cooler alternative. Equal host-wide pressure,
// missing signals and conflicting bottlenecks leave count balancing intact.
func (v resourceSample) coolerThan(h resourceSample) bool {
	return (h.cpu == sustainedPressure && v.cpu == lowPressure && v.memory < highPressure && v.memory != unknownPressure) ||
		(h.memory == sustainedPressure && v.memory == lowPressure && v.cpu < highPressure && v.cpu != unknownPressure)
}

func (r *rebalancer) avoidMove(source, target string) bool {
	if r == nil || r.resources == nil {
		return false
	}
	s, now := r.resources.snapshot(), time.Now()
	return s.sample(source, now).coolerThan(s.sample(target, now))
}
