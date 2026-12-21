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

package process

import (
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/stretchr/testify/require"
)

func newLastInsertIDTestProc() *Process {
	return &Process{Base: &BaseProcess{
		LastInsertID:          new(uint64),
		StatementLastInsertID: new(uint64),
	}}
}

func TestPublishStatementGeneratedIDs(t *testing.T) {
	proc := newLastInsertIDTestProc()
	proc.SetLastInsertID(7)

	proc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{})
	require.Equal(t, uint64(7), proc.GetLastInsertID())
	require.Zero(t, proc.GetStatementLastInsertID())
	require.Zero(t, proc.GetStatementFirstGeneratedID())

	proc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: 20, Last: 30})
	proc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: 10, Last: 15})
	proc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: 50, Last: 60})
	proc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{})
	require.Equal(t, uint64(10), proc.GetStatementFirstGeneratedID())
	require.Equal(t, uint64(60), proc.GetStatementLastInsertID())
	require.Equal(t, uint64(60), proc.GetLastInsertID())

	proc.ResetStatementInsertIDs()
	require.Equal(t, uint64(60), proc.GetLastInsertID())
	require.Zero(t, proc.GetStatementFirstGeneratedID())
	require.Zero(t, proc.GetStatementLastInsertID())
	proc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: 70, Last: 80})
	require.Equal(t, uint64(70), proc.GetStatementFirstGeneratedID())

	noStatement := &Process{Base: &BaseProcess{LastInsertID: new(uint64)}}
	noStatement.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: 4, Last: 5})
	require.Equal(t, uint64(5), noStatement.GetLastInsertID())
	require.Zero(t, noStatement.GetStatementLastInsertID())

	noBase := &Process{}
	noBase.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: 3, Last: 3})
	noBase.SetLastInsertID(3)
	noBase.ResetStatementInsertIDs()
	require.Zero(t, noBase.GetStatementLastInsertID())
	require.Zero(t, noBase.GetStatementFirstGeneratedID())
}

// TestParallelScopesPublishOneLastInsertID runs two statements on one shared
// BaseProcess. Each statement's scopes publish concurrently; afterwards the
// first and last candidates are stable across concurrent publications.
func TestParallelScopesPublishOneLastInsertID(t *testing.T) {
	proc := newLastInsertIDTestProc()
	const scopes = 16
	const batches = 100

	for stmt, base := range []uint64{100000, 100} {
		proc.ResetStatementInsertIDs()
		var wg sync.WaitGroup
		for i := 0; i < scopes; i++ {
			scope := &Process{Base: proc.Base}
			value := base + uint64(i)
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := uint64(0); j < batches; j++ {
					id := value + j*scopes
					scope.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: id, Last: id})
				}
			}()
		}
		wg.Wait()
		require.Equal(t, base, proc.GetStatementFirstGeneratedID(), "statement %d", stmt)
		want := base + scopes*batches - 1
		require.Equal(t, want, proc.GetStatementLastInsertID(), "statement %d", stmt)
		require.Equal(t, want, proc.GetLastInsertID(), "statement %d", stmt)
	}
}

func TestWrittenInsertIDs(t *testing.T) {
	proc := newLastInsertIDTestProc()
	proc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: 8, Last: 12})
	proc.PublishWrittenInsertIDs(WrittenInsertIDs{Changed: 2})
	packet, generated := proc.ConflictInsertIDs(false)
	require.Equal(t, uint64(2), packet)
	require.Zero(t, generated)
	proc.PublishWrittenInsertIDs(WrittenInsertIDs{Inserted: 11})
	proc.PublishWrittenInsertIDs(WrittenInsertIDs{Inserted: 9})
	packet, generated = proc.ConflictInsertIDs(false)
	require.Equal(t, uint64(9), packet)
	require.Equal(t, packet, generated)
	proc.ResetStatementInsertIDs()
	require.Zero(t, proc.GetWrittenInsertIDs())
}

func TestIgnoreInsertIDs(t *testing.T) {
	proc := newLastInsertIDTestProc()
	check := func(rows, packet, register uint64) {
		t.Helper()
		got, generated := proc.IgnoreInsertIDs(rows)
		require.Equal(t, packet, got)
		require.Equal(t, register, generated)
	}
	proc.PublishStatementGeneratedIDs(incrservice.GeneratedIDs{First: 9, Last: 10})
	check(0, 0, 0)
	check(1, 9, 0)
	proc.PublishWrittenInsertIDs(WrittenInsertIDs{Explicit: 21})
	check(1, 21, 0)
	proc.PublishWrittenInsertIDs(WrittenInsertIDs{Inserted: 9})
	check(2, 9, 9)
	proc.ResetStatementInsertIDs()
	check(1, 0, 0)
}
