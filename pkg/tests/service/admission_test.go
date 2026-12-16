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

package service

import (
	"context"
	"flag"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/testutil/clusteradmission"
)

// runInPrivateAdmissionProcess runs a top-level test in a child and reports
// whether the caller should return. These tests start no services. The admission
// manager reads TMPDIR at process startup, so a private child can exercise real
// leases without queuing an exclusive request behind other packages' clusters.
func runInPrivateAdmissionProcess(t *testing.T) bool {
	t.Helper()
	const childEnv = "MO_TEST_SERVICE_ADMISSION_CHILD"
	if os.Getenv(childEnv) == t.Name() {
		return false
	}
	args := []string{"-test.run=^" + t.Name() + "$", "-test.timeout=45s"}
	if coverDir := flag.Lookup("test.gocoverdir"); coverDir != nil && coverDir.Value.String() != "" {
		args = append(args, "-test.gocoverdir="+coverDir.Value.String())
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
	cmd.Env = append(os.Environ(), childEnv+"="+t.Name(), "TMPDIR="+t.TempDir())
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	return true
}

func TestClusterAdmissionCoversServiceClusterLifecycle(t *testing.T) {
	if runInPrivateAdmissionProcess(t) {
		return
	}

	c := &testCluster{
		logger:  zap.NewNop(),
		stopper: stopper.NewStopper("cluster-admission-test"),
	}
	c.opt.keepData = true

	require.NoError(t, c.acquireAdmissionLocked())
	require.NotNil(t, c.mu.admission)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := clusteradmission.Acquire(ctx)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState), "unexpected admission error: %v", err)
	c.mu.status = ServiceStarted
	require.NoError(t, c.Close())
	require.Nil(t, c.mu.admission)
}
