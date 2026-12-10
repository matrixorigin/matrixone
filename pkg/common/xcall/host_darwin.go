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


package xcall

import (
	"sync"

	"github.com/ebitengine/purego"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// libSystem is macOS's C library. The Mach host statistics that
// pkg/common/system needs are only reachable through it, so they come through
// this bridge like every other native call outside the allocator.
const libSystemPath = "/usr/lib/libSystem.B.dylib"

const (
	hostVMInfo      = 2  // HOST_VM_INFO
	hostVMInfoCount = 15 // HOST_VM_INFO_COUNT: sizeof(vm_statistics_data_t) / sizeof(integer_t)
	kernSuccess     = 0
)

// vmStatistics is vm_statistics_data_t: 15 natural_t counters, of which the
// first three are read.
type vmStatistics struct {
	FreeCount     uint32
	ActiveCount   uint32
	InactiveCount uint32
	_             [hostVMInfoCount - 3]uint32
}

var mach struct {
	once               sync.Once
	err                error
	machHostSelf       func() uint32
	machTaskSelf       func() uint32
	machPortDeallocate func(task, name uint32) int32
	hostStatistics     func(host uint32, flavor int32, info *vmStatistics, count *uint32) int32
	hostPageSize       func(host uint32, size *uint64) int32
}

func loadMach() error {
	mach.once.Do(func() {
		h, err := purego.Dlopen(libSystemPath, purego.RTLD_NOW|purego.RTLD_GLOBAL)
		if err != nil {
			mach.err = moerr.NewInternalErrorNoCtxf("xcall: dlopen %s: %v", libSystemPath, err)
			return
		}
		purego.RegisterLibFunc(&mach.machHostSelf, h, "mach_host_self")
		purego.RegisterLibFunc(&mach.machTaskSelf, h, "mach_task_self")
		purego.RegisterLibFunc(&mach.machPortDeallocate, h, "mach_port_deallocate")
		purego.RegisterLibFunc(&mach.hostStatistics, h, "host_statistics")
		purego.RegisterLibFunc(&mach.hostPageSize, h, "host_page_size")
	})
	return mach.err
}

// HostVMPages returns the host's free and inactive page counts and the
// kernel page size they are counted in (host_page_size, which is the kernel's
// even where the process's own page size differs, as under Rosetta).
func HostVMPages() (free, inactive, pageSize uint64, err error) {
	if err = loadMach(); err != nil {
		return
	}
	host := mach.machHostSelf()
	defer mach.machPortDeallocate(mach.machTaskSelf(), host)
	var stats vmStatistics
	count := uint32(hostVMInfoCount)
	if rc := mach.hostStatistics(host, hostVMInfo, &stats, &count); rc != kernSuccess {
		return 0, 0, 0, moerr.NewInternalErrorNoCtxf("host_statistics error=%d", rc)
	}
	var size uint64
	if rc := mach.hostPageSize(host, &size); rc != kernSuccess {
		return 0, 0, 0, moerr.NewInternalErrorNoCtxf("host_page_size error=%d", rc)
	}
	return uint64(stats.FreeCount), uint64(stats.InactiveCount), size, nil
}
