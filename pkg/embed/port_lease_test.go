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

package embed

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gofrs/flock"
	"github.com/stretchr/testify/require"
)

type leaseTestService struct {
	started chan struct{}
	stop    chan struct{}
	done    chan struct{}
}

func (s *leaseTestService) Start() error {
	go func() {
		close(s.started)
		<-s.stop
		close(s.done)
	}()
	return nil
}

func (*leaseTestService) Close() error { return errors.New("close failed") }

func TestFailedClusterPortLeaseSurvivesGC(t *testing.T) {
	const childEnv = "MO_TEST_FAILED_CLUSTER_PORT_CHILD"
	const readyEnv = "MO_TEST_FAILED_CLUSTER_PORT_READY"
	if os.Getenv(childEnv) == "1" {
		// This worker represents a service operation still unwinding after
		// Close returned an error. It does not keep the cluster reachable.
		service := &leaseTestService{started: make(chan struct{}), stop: make(chan struct{}), done: make(chan struct{})}
		require.NoError(t, service.Start())
		<-service.started

		finalized := make(chan struct{})
		base := func() uint64 {
			lease, err := acquireClusterPortLease()
			require.NoError(t, err)
			op := &operator{state: started, testing: true}
			op.reset.svc = service
			c := &cluster{state: started, services: []*operator{op}, portLease: lease}
			require.Error(t, c.Close())
			runtime.SetFinalizer(c, func(*cluster) { close(finalized) })
			return lease.base
		}()
		runtime.GC()
		select {
		case <-finalized:
		case <-time.After(10 * time.Second):
			t.Fatal("cluster did not become unreachable")
		}
		// The cluster finalizer itself can retain its fields until the next GC.
		for i := 0; i < 5; i++ {
			runtime.GC()
			runtime.Gosched()
		}
		// The parent treats a successful read as the GC barrier. Publish only
		// the complete port number, never an empty or partially written file.
		ready := os.Getenv(readyEnv)
		tmp := ready + ".tmp"
		require.NoError(t, os.WriteFile(tmp, []byte(strconv.FormatUint(base, 10)), 0600))
		require.NoError(t, os.Rename(tmp, ready))
		_, err := io.Copy(io.Discard, os.Stdin)
		require.NoError(t, err)
		close(service.stop)
		<-service.done
		return
	}

	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFailedClusterPortLeaseSurvivesGC$", "-test.timeout=25s")
	cmd.Env = append(os.Environ(), childEnv+"=1", readyEnv+"="+ready, "TMPDIR="+dir)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	stdin, err := cmd.StdinPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	waited := false
	t.Cleanup(func() {
		_ = stdin.Close()
		if !waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})

	var contents []byte
	require.Eventually(t, func() bool {
		contents, err = os.ReadFile(ready)
		return err == nil
	}, 20*time.Second, 10*time.Millisecond, "child did not reach the GC barrier")
	base, err := strconv.ParseUint(strings.TrimSpace(string(contents)), 10, 64)
	require.NoError(t, err)
	path := filepath.Join(dir, "mo-test-port-leases", fmt.Sprintf("%d.lock", base))
	lock := flock.New(path)
	t.Cleanup(func() { require.NoError(t, lock.Close()) })
	locked, err := lock.TryLock()
	require.NoError(t, err)
	if locked {
		_ = lock.Close()
	}
	require.False(t, locked, "worker is still alive after the fixture became unreachable")

	require.NoError(t, stdin.Close())
	err = cmd.Wait()
	waited = true
	require.NoError(t, err, "child output: %s", output.String())
	locked, err = lock.TryLock()
	require.NoError(t, err)
	require.True(t, locked, "process exit must release the range")
	require.NoError(t, lock.Close())
}
