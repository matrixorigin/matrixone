// Copyright 2021 - 2022 Matrix Origin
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

package system

import (
	"testing"

	"github.com/shirou/gopsutil/v3/mem"
	"github.com/stretchr/testify/require"
)

func TestDarwinMemoryPressure(t *testing.T) {
	const gib = uint64(1 << 30)
	// Only 1 GiB is free, but the kernel also reports 3 GiB inactive.
	m := darwinMemoryStats(&mem.VirtualMemoryStat{
		Total: 16 * gib, Free: gib, Inactive: 3 * gib, Available: 4 * gib, Used: 12 * gib,
	})
	require.Equal(t, gib, m.Free)
	require.Equal(t, 15*gib, m.Used)
	require.Equal(t, 12*gib, hostPressureUsage(m))

	// With no inactive pages, the same free bytes mean high pressure.
	m = darwinMemoryStats(&mem.VirtualMemoryStat{
		Total: 16 * gib, Free: gib, Available: gib, Used: 15 * gib,
	})
	require.Equal(t, 15*gib, hostPressureUsage(m))
}
