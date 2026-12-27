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

package embed

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"
)

// Run the real wire assertion with a failing first read and a successful
// second read. A retry of the assertion would hide the original failure.
func probePartitionExtremaFailure(t *testing.T, firstErr error, message string) {
	t.Helper()
	probe := &recordingFailNowTB{TB: t}
	wantMin := sql.NullString{String: "10", Valid: true}
	wantMax := sql.NullString{String: "50", Valid: true}
	reads := 0
	read := func(context.Context) (sql.NullString, sql.NullString, error) {
		reads++
		if reads == 1 {
			if firstErr != nil {
				return sql.NullString{}, sql.NullString{}, firstErr
			}
			return sql.NullString{String: "-999", Valid: true}, sql.NullString{String: "999", Valid: true}, nil
		}
		return wantMin, wantMax, nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		checkFlushedPartitionExtrema(probe, t.Context(), func(context.Context) (bool, error) {
			return true, nil
		}, read, wantMin, wantMax)
	}()
	<-done
	require.Equal(t, 1, reads, "retried the result under test")
	require.True(t, probe.failed)
	require.NotEmpty(t, probe.errors)
	require.Contains(t, probe.errors[0], message)
}

func TestPartitionDDLR10ExtremaWrongThenRight(t *testing.T) {
	probePartitionExtremaFailure(t, nil, "-999")
}

func TestPartitionDDLR10ExtremaErrorThenRight(t *testing.T) {
	probePartitionExtremaFailure(t, sql.ErrConnDone, sql.ErrConnDone.Error())
}
