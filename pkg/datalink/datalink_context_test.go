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

package datalink

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func readTestProcess(ctx context.Context, fs fileservice.FileService) *process.Process {
	return &process.Process{Ctx: ctx, Base: &process.BaseProcess{FileService: fs, SessionInfo: process.SessionInfo{Account: "sys", Role: "moadmin"}}}
}

func TestDatalinkReadRangeAtEOF(t *testing.T) {
	file := filepath.Join(t.TempDir(), "input")
	require.NoError(t, os.WriteFile(file, []byte("abcd"), 0600))
	proc := readTestProcess(t.Context(), nil)
	for _, tc := range []struct {
		name         string
		offset, size int64
		want         string
		emptyRange   bool
	}{
		{"within", 1, 2, "bc", false},
		{"cross EOF", 1, 8, "bcd", false},
		{"at EOF", 4, 8, "", false},
		{"past EOF", 10, 8, "", false},
		{"unbounded at EOF", 4, -1, "", false},
		{"zero size", 0, 0, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dl, err := NewDatalink(fmt.Sprintf("file://%s?offset=%d&size=%d", file, tc.offset, tc.size), proc)
			require.NoError(t, err)
			got, err := dl.GetBytes(proc)
			if tc.emptyRange {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrEmptyRange), "%v", err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}
