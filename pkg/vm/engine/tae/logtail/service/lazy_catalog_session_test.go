// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package service

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestLazyCatalogFilterState_BeginActivation(t *testing.T) {
	s := &lazyCatalogFilterState{}

	ok := s.beginActivation(10, 1)
	assert.False(t, ok)

	s.configure([]uint32{0})
	assert.True(t, s.enabled)

	ok = s.beginActivation(10, 1)
	assert.True(t, ok)
	assert.Equal(t, uint64(1), s.activatingSeqByAccount[10])
}

func TestLazyCatalogFilterState_CompleteActivation(t *testing.T) {
	s := &lazyCatalogFilterState{}
	s.configure([]uint32{0})

	s.beginActivation(10, 1)

	ok := s.completeActivation(10, 1)
	assert.True(t, ok)

	_, inActivating := s.activatingSeqByAccount[10]
	assert.False(t, inActivating)

	assert.True(t, s.activeAccounts.contains(10))
}

func TestLazyCatalogFilterState_CompleteActivation_StaleSeq(t *testing.T) {
	s := &lazyCatalogFilterState{}
	s.configure([]uint32{0})

	s.beginActivation(10, 1)
	s.beginActivation(10, 2)

	ok := s.completeActivation(10, 1)
	assert.False(t, ok)

	ok = s.completeActivation(10, 2)
	assert.True(t, ok)
}

func TestLazyCatalogFilterState_ConfigureIdempotent(t *testing.T) {
	s := &lazyCatalogFilterState{}
	s.configure([]uint32{0})
	s.configure([]uint32{5})

	assert.True(t, s.activeAccounts.contains(0))
	assert.True(t, s.activeAccounts.contains(5))
}

func TestLazyCatalogFilterState_RefreshActiveAccountsSnapshot(t *testing.T) {
	s := &lazyCatalogFilterState{}
	s.configure([]uint32{0, 5, 10})

	snapshot := s.activeAccounts
	if assert.NotNil(t, snapshot) {
		assert.True(t, snapshot.contains(0))
		assert.True(t, snapshot.contains(5))
		assert.True(t, snapshot.contains(10))
	}

	s.beginActivation(20, 1)
	assert.True(t, s.completeActivation(20, 1))

	assert.False(t, snapshot.contains(20))
	current := s.activeAccounts
	assert.True(t, current.contains(20))
	s.configure([]uint32{10, 20})
	assert.Same(t, current, s.activeAccounts)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for id := uint32(21); id < 256; id++ {
			s.beginActivation(id, uint64(id))
			s.completeActivation(id, uint64(id))
		}
	}()
	for id := uint32(21); id < 256; id++ {
		assert.False(t, current.contains(id))
	}
	<-done
	assert.True(t, s.activeAccounts.contains(255))
}

func BenchmarkLazyCatalogActivationSet(b *testing.B) {
	for _, n := range []int{4000, 8000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				s := &lazyCatalogFilterState{}
				s.configure([]uint32{0})
				for id := uint32(1); id <= uint32(n); id++ {
					s.beginActivation(id, uint64(id))
					s.completeActivation(id, uint64(id))
				}
				if !s.activeAccounts.contains(uint32(n)) || s.activeAccounts.contains(uint32(n+1)) {
					b.Fatal("unexpected active accounts")
				}
			}
		})
	}
}

func TestLazyCatalogFilterState_AbortActivation(t *testing.T) {
	s := &lazyCatalogFilterState{}
	s.configure([]uint32{0})
	s.beginActivation(10, 1)

	assert.True(t, s.abortActivation(10, 1))
	_, ok := s.activatingSeqByAccount[10]
	assert.False(t, ok)

	s.beginActivation(10, 2)
	assert.False(t, s.abortActivation(10, 1))
	assert.True(t, s.abortActivation(10, 2))
}
