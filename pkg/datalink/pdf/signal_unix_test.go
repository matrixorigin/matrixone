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

//go:build unix

package pdf

import (
	"context"
	"os/exec"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestGetPlainTextLimitedPdfToTextSignalAndStartClassification(t *testing.T) {
	defer reset(PDFTOTEXT_EXISTS)
	PDFTOTEXT_EXISTS = true
	origCmd := pdftotext_command
	t.Cleanup(func() { pdftotext_command = origCmd })

	// Crash signals on malformed PDF input must map to deterministic ErrInvalidInput
	// so downstream datalink error classification treats the row as permanently bad.
	for _, sigName := range []string{"SEGV", "BUS", "ABRT", "FPE", "ILL"} {
		t.Run("crash/"+sigName, func(t *testing.T) {
			pdftotext_command = func(ctx context.Context) *exec.Cmd {
				return exec.CommandContext(ctx, "sh", "-c", "ulimit -c 0; kill -s "+sigName+" $$")
			}
			_, err := GetPlainTextLimited(t.Context(), []byte("%PDF-1.4"), 64)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "expected ErrInvalidInput for SIG%s, got %v", sigName, err)
		})
	}

	// External kills (OOM SIGKILL, pod shutdown SIGTERM), loader/exec exit 126/127,
	// and binary start failures must remain retryable ErrInternal.
	for _, tc := range []struct {
		name string
		cmd  func(ctx context.Context) *exec.Cmd
	}{
		{
			name: "SIGKILL",
			cmd: func(ctx context.Context) *exec.Cmd {
				return exec.CommandContext(ctx, "sh", "-c", "kill -s KILL $$")
			},
		},
		{
			name: "SIGTERM",
			cmd: func(ctx context.Context) *exec.Cmd {
				return exec.CommandContext(ctx, "sh", "-c", "kill -s TERM $$")
			},
		},
		{
			name: "exit126",
			cmd: func(ctx context.Context) *exec.Cmd {
				return exec.CommandContext(ctx, "sh", "-c", "exit 126")
			},
		},
		{
			name: "exit127",
			cmd: func(ctx context.Context) *exec.Cmd {
				return exec.CommandContext(ctx, "sh", "-c", "exit 127")
			},
		},
		{
			name: "start_missing_binary",
			cmd: func(ctx context.Context) *exec.Cmd {
				return exec.CommandContext(ctx, "/nonexistent/mo-pdftotext-missing-binary")
			},
		},
	} {
		t.Run("retryable/"+tc.name, func(t *testing.T) {
			pdftotext_command = tc.cmd
			_, err := GetPlainTextLimited(t.Context(), []byte("%PDF-1.4"), 64)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "expected ErrInternal for %s, got %v", tc.name, err)
		})
	}
}
