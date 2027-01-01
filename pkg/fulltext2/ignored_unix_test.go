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

package fulltext2

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/datalink/pdf"
	"github.com/stretchr/testify/require"
)

func TestDatalinkErrorClassifiesPdftotextCrashSignalsPermanentAndExternalKillsRetryable(t *testing.T) {
	origExists := pdf.PDFTOTEXT_EXISTS
	pdf.PDFTOTEXT_EXISTS = true
	t.Cleanup(func() { pdf.PDFTOTEXT_EXISTS = origExists })

	const docURL = "stage://s/docs/malformed.pdf"

	installFakePdftotext := func(t *testing.T, scriptBody string) {
		t.Helper()
		dir := t.TempDir()
		bin := filepath.Join(dir, "pdftotext")
		err := os.WriteFile(bin, []byte("#!/bin/sh\n"+scriptBody+"\n"), 0o755)
		require.NoError(t, err)
		t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	}

	// Deterministic crash signals (malformed PDF crashing Poppler) -> ErrIndexDatalink.
	for _, sigName := range []string{"SEGV", "BUS", "ABRT", "FPE", "ILL"} {
		t.Run("permanent/SIG"+sigName, func(t *testing.T) {
			installFakePdftotext(t, "ulimit -c 0; kill -s "+sigName+" $$")
			_, err := pdf.GetPlainTextLimited(t.Context(), []byte("%PDF-1.4"), 64<<20)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "expected ErrInvalidInput for SIG%s, got %v", sigName, err)

			classified := DatalinkError(docURL, err)
			require.True(t, moerr.IsMoErrCode(classified, moerr.ErrIndexDatalink), "SIG%s must classify as ErrIndexDatalink, got %v", sigName, classified)
		})
	}

	// External kills (OOM SIGKILL / SIGTERM) and exec/loader exit 126/127 -> retryable.
	for _, tc := range []struct {
		name   string
		script string
	}{
		{name: "SIGKILL", script: "kill -s KILL $$"},
		{name: "SIGTERM", script: "kill -s TERM $$"},
		{name: "exit126", script: "exit 126"},
		{name: "exit127", script: "exit 127"},
	} {
		t.Run("retryable/"+tc.name, func(t *testing.T) {
			installFakePdftotext(t, tc.script)
			_, err := pdf.GetPlainTextLimited(t.Context(), []byte("%PDF-1.4"), 64<<20)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "expected ErrInternal for %s, got %v", tc.name, err)

			classified := DatalinkError(docURL, err)
			require.Equal(t, err, classified, "%s must remain retryable, got %v", tc.name, classified)
		})
	}
}
