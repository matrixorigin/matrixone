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

package malloc

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMpoolProfileFractionConfig(t *testing.T) {
	defaultFraction := GetDefaultConfig().MpoolFullStackFraction
	require.NotNil(t, defaultFraction)
	require.Equal(t, uint32(10), *defaultFraction)
	WithTempDefaultConfig(GetDefaultConfig(), func() {
		SetDefaultConfig(Config{MpoolProfiling: ptrTo(true)})
		require.Equal(t, uint32(10), MpoolProfileFraction())
		SetDefaultConfig(Config{MpoolFullStackFraction: ptrTo(uint32(1))})
		require.Equal(t, uint32(1), MpoolProfileFraction())
	})

	initial := MpoolProfileFraction()
	WithTempDefaultConfig(Config{}, func() {
		require.Zero(t, MpoolProfileFraction())
		SetDefaultConfig(Config{MpoolProfiling: ptrTo(true)})
		require.Equal(t, uint32(1), MpoolProfileFraction())
		for _, fraction := range []uint32{0, 1, 10} {
			SetDefaultConfig(Config{MpoolFullStackFraction: &fraction})
			require.Equal(t, max(1, fraction), MpoolProfileFraction())
		}
		SetDefaultConfig(Config{MpoolProfiling: ptrTo(false)})
		require.Zero(t, MpoolProfileFraction())

		// Disjoint concurrent patches must both survive the merge.
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, delta := range []Config{
			{MpoolProfiling: ptrTo(true)}, {MpoolFullStackFraction: ptrTo(uint32(16))},
		} {
			wg.Go(func() {
				<-start
				SetDefaultConfig(delta)
			})
		}
		close(start)
		wg.Wait()
		require.Equal(t, uint32(16), MpoolProfileFraction())
	})
	require.Equal(t, initial, MpoolProfileFraction())
}
