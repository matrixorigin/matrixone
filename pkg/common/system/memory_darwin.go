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
	"github.com/elastic/gosigar"
	"github.com/shirou/gopsutil/v3/mem"
)

// The pinned gosigar assumes 4 KiB pages. gopsutil uses the Mach kernel
// page size, which can be 16 KiB on Apple silicon.
func readHostMemory() (gosigar.Mem, error) {
	m, err := mem.VirtualMemory()
	if err != nil {
		return gosigar.Mem{}, err
	}
	return darwinMemoryStats(m), nil
}

func darwinMemoryStats(m *mem.VirtualMemoryStat) gosigar.Mem {
	return gosigar.Mem{
		Total:      m.Total,
		Free:       m.Free,
		Used:       m.Total - m.Free,
		ActualFree: m.Available,
		ActualUsed: m.Used,
	}
}
