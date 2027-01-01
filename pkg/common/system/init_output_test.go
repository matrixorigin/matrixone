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
	"bytes"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"testing"

	"github.com/elastic/gosigar"
	"github.com/elastic/gosigar/cgroup"
	"github.com/stretchr/testify/require"
)

// initOnlyEnv makes the test binary exit as soon as package initialization
// is done, so the child process's output is what init wrote.
const initOnlyEnv = "MO_SYSTEM_TEST_INIT_ONLY"

func TestMain(m *testing.M) {
	if os.Getenv(initOnlyEnv) == "1" {
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// TestInitWritesNothingToStdout guards programs that link this package:
// init runs before their main can configure logging, and command line tools
// such as mo-dump write their result to stdout, so a line printed by init
// would become part of that result.
func TestInitWritesNothingToStdout(t *testing.T) {
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), initOnlyEnv+"=1")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	require.NoError(t, cmd.Run(), "stderr: %s", stderr.String())
	require.Empty(t, stdout.String())
	require.Positive(t, GoMaxProcs())
}

// TestInitQuotaFailuresGoToStderr covers the fallback branches init can take
// when a quota source cannot be read (in a container without a CPU or memory
// controller, or without host memory stats): each failure is reported once,
// in the order read, to the writer init gives (stderr), and the quota falls
// back as before.
func TestInitQuotaFailuresGoToStderr(t *testing.T) {
	savedCPU, savedMem, savedRefresh := cpuNum.Load(), memoryTotal.Load(), lastQuotaRefreshTime.Load()
	t.Cleanup(func() {
		cpuNum.Store(savedCPU)
		memoryTotal.Store(savedMem)
		lastQuotaRefreshTime.Store(savedRefresh)
	})

	const hostTotal = uint64(8 << 30)
	cgroupErr := errors.New("no cgroup controller")
	hostErr := errors.New("no host memory stats")
	failCPU := func(int) (cgroup.CPUSubsystem, error) { return cgroup.CPUSubsystem{}, cgroupErr }
	failMem := func(int) (int64, error) { return 0, cgroupErr }
	failHost := func() (gosigar.Mem, error) { return gosigar.Mem{}, hostErr }
	host := func() (gosigar.Mem, error) { return gosigar.Mem{Total: hostTotal}, nil }

	for _, tc := range []struct {
		name    string
		initMem uint64
		src     quotaSources
		want    string
		wantCPU int32
		wantMem uint64
	}{
		{
			name:    "container without controllers or host stats",
			initMem: 0,
			src:     quotaSources{inContainer: true, cpuStats: failCPU, memLimit: failMem, hostMemory: failHost},
			want: "matrixone: failed to get cgroup cpu stats: no cgroup controller\n" +
				"matrixone: failed to get cgroup mem limit: no cgroup controller\n" +
				"matrixone: failed to get host memory stats: no host memory stats\n",
			wantCPU: 3,
			wantMem: 0,
		},
		{
			name:    "container without controllers falls back to host memory at init",
			initMem: 0,
			src:     quotaSources{inContainer: true, cpuStats: failCPU, memLimit: failMem, hostMemory: host},
			want: "matrixone: failed to get cgroup cpu stats: no cgroup controller\n" +
				"matrixone: failed to get cgroup mem limit: no cgroup controller\n",
			wantCPU: 3,
			wantMem: NormalizeMemoryCapacity(hostTotal),
		},
		{
			name:    "container preserves known quota on transient cgroup read error",
			initMem: 4 << 30,
			src:     quotaSources{inContainer: true, cpuStats: failCPU, memLimit: failMem, hostMemory: host},
			want: "matrixone: failed to get cgroup cpu stats: no cgroup controller\n" +
				"matrixone: failed to get cgroup mem limit: no cgroup controller\n",
			wantCPU: 3,
			wantMem: 4 << 30,
		},
		{
			name:    "container preserves known quota on zero cgroup reading",
			initMem: 4 << 30,
			src: quotaSources{
				inContainer: true,
				cpuStats:    failCPU,
				memLimit:    func(int) (int64, error) { return 0, nil },
				hostMemory:  host,
			},
			want:    "matrixone: failed to get cgroup cpu stats: no cgroup controller\n",
			wantCPU: 3,
			wantMem: 4 << 30,
		},
		{
			name:    "container explicit unlimited cgroup falls back to host memory",
			initMem: 4 << 30,
			src: quotaSources{
				inContainer: true,
				cpuStats:    failCPU,
				memLimit:    func(int) (int64, error) { return int64(cgroupV1Unlimited), nil },
				hostMemory:  host,
			},
			want:    "matrixone: failed to get cgroup cpu stats: no cgroup controller\n",
			wantCPU: 3,
			wantMem: NormalizeMemoryCapacity(hostTotal),
		},
		{
			name:    "host without memory stats",
			initMem: 5,
			src:     quotaSources{hostMemory: failHost},
			want:    "matrixone: failed to get host memory stats: no host memory stats\n",
			wantCPU: int32(runtime.NumCPU()),
			wantMem: 5,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cpuNum.Store(3)
			memoryTotal.Store(tc.initMem)
			var stderr bytes.Buffer
			refreshQuotaConfigFrom(tc.src, stderrQuotaReport(&stderr))
			require.Equal(t, tc.want, stderr.String())
			require.Equal(t, tc.wantCPU, cpuNum.Load())
			require.Equal(t, tc.wantMem, memoryTotal.Load())
		})
	}
}
