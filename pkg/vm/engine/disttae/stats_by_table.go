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

package disttae

import pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"

// statsByTable groups full statistics keys by their cleanup lifetime. Callers
// use the same locks as for the original cache. Dropping a table cannot visit
// unrelated tables or leave a secondary index behind.
type statsByTable[V any] map[uint64]tableStatsBucket[V]

// Most tables have a single key. Store it inline so that publishing statistics
// does not require a separate allocation for each table.
type tableStatsBucket[V any] struct {
	key    pb.StatsInfoKey
	value  V
	others map[pb.StatsInfoKey]V
}

func (m statsByTable[V]) lookup(key pb.StatsInfoKey) (V, bool) {
	b, ok := m[key.TableID]
	if !ok || b.key == key {
		return b.value, ok
	}
	v, ok := b.others[key]
	return v, ok
}

func (m statsByTable[V]) get(key pb.StatsInfoKey) V {
	v, _ := m.lookup(key)
	return v
}

func (m statsByTable[V]) set(key pb.StatsInfoKey, value V) {
	b, ok := m[key.TableID]
	if !ok || b.key == key {
		b.key, b.value = key, value
		m[key.TableID] = b
		return
	}
	if b.others == nil {
		b.others = make(map[pb.StatsInfoKey]V)
		m[key.TableID] = b
	}
	b.others[key] = value
}
