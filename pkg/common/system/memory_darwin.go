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

package system

import (
	"github.com/elastic/gosigar"
	"golang.org/x/sys/unix"

	"github.com/matrixorigin/matrixone/pkg/common/xcall"
)

// Read Mach counts directly: gosigar@40aab500bfac hard-codes <<12, which
// understates free and inactive memory fourfold on 16 KiB-page hosts.
func hostMemoryStats() (gosigar.Mem, error) {
	total, err := unix.SysctlUint64("hw.memsize")
	if err != nil {
		return gosigar.Mem{}, err
	}
	free, inactive, pageSize, err := xcall.HostVMPages()
	if err != nil {
		return gosigar.Mem{}, err
	}
	return memoryStatsFromPages(total, free, inactive, pageSize)
}
