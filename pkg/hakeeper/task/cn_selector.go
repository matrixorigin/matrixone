// Copyright 2024 Matrix Origin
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
	"container/heap"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

type rule func(pb.CNStoreInfo) bool

const accountLabel = "account"

// allowsTask keeps other tasks off the CNs that have a compute group. Such a CN
// runs only tasks of its own account, and none if the group is shared.
func allowsTask(labels map[string]string) rule {
	account := labels[accountLabel]
	return func(info pb.CNStoreInfo) bool {
		return info.ComputeGroup == "" || account != "" && info.ComputeGroupAccount == account
	}
}

func containsLabel(key, label string) func(info pb.CNStoreInfo) bool {
	return func(info pb.CNStoreInfo) bool {
		if key == accountLabel && info.ComputeGroup != "" {
			return info.ComputeGroupAccount == label
		}
		return contains(info.Labels[key].Labels, label)
	}
}

func withMemory(requirement uint64) func(info pb.CNStoreInfo) bool {
	return func(info pb.CNStoreInfo) bool {
		return info.Resource.MemTotal >= requirement
	}
}

func withCPU(requirement uint64) func(info pb.CNStoreInfo) bool {
	return func(info pb.CNStoreInfo) bool {
		return info.Resource.CPUTotal >= requirement
	}
}

func notExpired(cfg hakeeper.Config, currentTick uint64) func(info pb.CNStoreInfo) bool {
	return func(info pb.CNStoreInfo) bool {
		return !cfg.CNStoreExpired(info.Tick, currentTick)
	}
}

func matchAllRules(cn pb.CNStoreInfo, rules ...rule) bool {
	for _, rule := range rules {
		if !rule(cn) {
			return false
		}
	}
	return true
}

func (p *cnPool) selectCNs(rules ...rule) *cnPool {
	newPool := newCNPool()
	for _, cn := range p.sortedCN {
		if matchAllRules(cn.info, rules...) {
			newPool.freq[cn.uuid] = p.getFreq(cn.uuid)
			newPool.sortedCN = append(newPool.sortedCN, cn)
		}
	}
	heap.Init(newPool)
	return newPool
}

func contains(slice []string, val string) bool {
	for _, v := range slice {
		if strings.EqualFold(val, v) {
			return true
		}
	}
	return false
}
