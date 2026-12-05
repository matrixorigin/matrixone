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

package frontend

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestSessionSequenceInitializesSuccessiveStatements(t *testing.T) {
	ses := &Session{seqCurValues: make(map[uint64]string)}
	proc := &process.Process{Base: &process.BaseProcess{}}
	state := proc.Sequence()

	proc.Base.SessionInfo = process.SessionInfo{Database: "first"}
	ses.initSequence(proc)
	proc.Sequence().RecordValue(7, "first")
	proc.Sequence().SetLastValue("first")
	ses.AddSeqValues(proc)
	ses.SetSeqLastValue(proc)

	// doComQuery replaces SessionInfo for each statement, but the process
	// base and its synchronization owner remain the same.
	proc.Base.SessionInfo = process.SessionInfo{Database: "second"}
	ses.initSequence(proc)
	require.Same(t, state, proc.Sequence())
	value, ok := proc.Sequence().Value(7)
	require.True(t, ok)
	require.Equal(t, "first", value)
	require.Equal(t, "first", proc.Sequence().LastValue())
	require.Empty(t, proc.Sequence().AddedValues())

	proc.Sequence().MarkDeleted(7)
	ses.DeleteSeqValues(proc)
	proc.Base.SessionInfo = process.SessionInfo{Database: "third"}
	ses.initSequence(proc)
	_, ok = proc.Sequence().Value(7)
	require.False(t, ok)
	require.Empty(t, proc.Sequence().DeletedKeys())
}
