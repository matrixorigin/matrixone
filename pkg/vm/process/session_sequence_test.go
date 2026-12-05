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

package process

import (
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func exerciseSequenceSessionStates(states ...*SessionInfo) {
	const workers = 8
	const iterations = 200
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		state := states[worker%len(states)]
		wg.Add(1)
		go func(id int, info *SessionInfo) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				key := uint64((id + i) % 4)
				value := strconv.Itoa(id*iterations + i)
				info.SetSeqAddValue(key, value)
				info.SetSeqCurValue(key, value)
				info.SetSeqLastValue(value)
				info.AppendSeqDeleteKey(key)
				_, _ = info.GetSeqAddValue(key)
				_, _ = info.GetSeqCurValue(key)
				_, _, _, _ = info.GetSeqValues(key)
				_ = info.GetSeqLastValue()
				_ = info.HasSeqAddValues()
				_ = info.HasSeqDeleteKeys()
				_ = info.SnapshotSeqAddValues()
				_ = info.SnapshotSeqDeleteKeys()
			}
		}(worker, state)
	}
	wg.Wait()
}

func TestSessionInfoSequenceStateConcurrent(t *testing.T) {
	t.Run("zero value fallback", func(t *testing.T) {
		info := &SessionInfo{}
		exerciseSequenceSessionStates(info)
		require.True(t, info.HasSeqAddValues())
		require.True(t, info.HasSeqDeleteKeys())
		require.NotEmpty(t, info.GetSeqLastValue())
	})

	t.Run("copies share synchronization", func(t *testing.T) {
		proc := &Process{Base: &BaseProcess{}}
		proc.InitSeq()
		left := proc.GetSessionInfo()
		right := *left
		exerciseSequenceSessionStates(left, &right)
		require.True(t, left.HasSeqAddValues())
		require.True(t, right.HasSeqDeleteKeys())
		require.NotEmpty(t, right.GetSeqLastValue())
		left.AppendSeqDeleteKey(42)
		require.Contains(t, right.SnapshotSeqDeleteKeys(), uint64(42))
		left.SetSeqLastValue("shared")
		require.Equal(t, "shared", right.GetSeqLastValue())
	})

	t.Run("concurrent init and access", func(t *testing.T) {
		proc := &Process{Base: &BaseProcess{}}
		info := proc.GetSessionInfo()
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			proc.InitSeq()
		}()
		go func() {
			defer wg.Done()
			<-start
			exerciseSequenceSessionStates(info)
		}()
		close(start)
		wg.Wait()
	})
}
