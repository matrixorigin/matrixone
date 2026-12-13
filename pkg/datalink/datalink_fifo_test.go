//go:build linux || darwin || freebsd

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
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDatalinkReadsFIFO(t *testing.T) {
	fifo := filepath.Join(t.TempDir(), "input")
	require.NoError(t, syscall.Mkfifo(fifo, 0600))
	proc := readTestProcess(t.Context(), nil)
	dl, err := NewDatalink("file://"+fifo+"?size=8", proc)
	require.NoError(t, err)

	written := make(chan error, 1)
	go func() {
		f, err := os.OpenFile(fifo, os.O_WRONLY, 0)
		if err != nil {
			written <- err
			return
		}
		_, err = io.WriteString(f, "abc")
		written <- errors.Join(err, f.Close())
	}()
	got, err := dl.GetBytes(proc)
	require.NoError(t, err)
	require.Equal(t, "abc", string(got))
	require.NoError(t, <-written)
}
