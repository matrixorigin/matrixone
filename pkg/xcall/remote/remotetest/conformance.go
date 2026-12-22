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

package remotetest

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
)

// Op is a routine the conformance suite calls. Every op takes one BIGINT.
type Op int

const (
	// OpEcho returns its argument as one BIGINT.
	OpEcho Op = iota
	// OpPair returns (x + 1, x * 2) as two BIGINTs, and NULLs for NULL.
	OpPair
	// OpFail fails every call in user code.
	OpFail
	// OpInvalid is a definition the server refuses to validate.
	OpInvalid
)

// ConformanceRows is the number of rows of a conformance call. A target's
// client must have MaxBatchRows below it, so a call spans input batches.
const ConformanceRows = 5

// Target is a server of the remote UDF protocol under test.
type Target struct {
	// Client is a client of the server that serves Language and resolves
	// artifacts from the routine.
	Client   *remote.Client
	Language string
	// Routine is a call of op that carries its artifact. Want is [0].
	Routine func(t *testing.T, op Op) *remote.Routine
}

var invocations atomic.Uint64

// call runs routine over values (nil is NULL) and returns its outputs,
// each value printed, NULL as "NULL".
func call(t *testing.T, target Target, r *remote.Routine, values []*int64) ([][]string, error) {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	defer mpool.DeleteMPool(mp)
	input := vector.NewVec(types.T_int64.ToType(), mp)
	defer input.Free(mp)
	for _, value := range values {
		if value == nil {
			require.NoError(t, vector.AppendFixed(input, int64(0), true, mp))
		} else {
			require.NoError(t, vector.AppendFixed(input, *value, false, mp))
		}
	}
	outputs := make([]vector.FunctionResultWrapper, len(r.Want))
	for i, k := range r.Want {
		outputs[i] = vector.NewFunctionResultWrapper(r.Returns[k], mp)
		defer outputs[i].Free()
	}
	n := invocations.Add(1)
	tuple := protocol.FencingTuple{
		AccountID:   r.FunctionRef.AccountID,
		StatementID: "conformance",
		GroupID: fmt.Sprintf("py1/%d/%s",
			time.Now().Add(protocol.GroupIdentityLifetime).UnixMilli(),
			uuid.NewSHA1(uuid.Nil, []byte(fmt.Sprintf("%s/%d/%d", target.Language, time.Now().UnixNano(), n)))),
		GroupEpoch:   1,
		InvocationID: fmt.Sprintf("invocation-%d", n),
		LeaseEpoch:   1,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := target.Client.Call(ctx, r, statement(), tuple, []*vector.Vector{input}, len(values), outputs, mp); err != nil {
		return nil, err
	}
	got := make([][]string, len(outputs))
	for i, output := range outputs {
		vec := output.GetResultVector()
		require.Equal(t, len(values), vec.Length())
		column := vector.MustFixedColNoTypeCheck[int64](vec)
		got[i] = make([]string, len(values))
		for row := range values {
			got[i][row] = "NULL"
			if !vec.IsNull(uint64(row)) {
				got[i][row] = strconv.FormatInt(column[row], 10)
			}
		}
	}
	return got, nil
}

func statement() *remote.Statement {
	return &remote.Statement{
		ID: "conformance",
		StatementContext: &udf.StatementContext{
			ContractVersion:       udf.StatementContextContractVersion,
			StatementTimestampUTC: 1704067200123456,
			TimezoneKind:          "FIXED_OFFSET",
			TimezoneOffsetMinutes: 480,
			SQLMode:               []string{"ANSI"},
			CurrentDatabase:       "udf",
			CurrentUser:           "root",
			CurrentRole:           "moadmin",
			ConnectionCollation:   "utf8mb4_bin",
		},
		SecurityFrame: &udf.SecurityFrame{ContractVersion: udf.SecurityFrameContractVersion, Mode: "INVOKER"},
	}
}

func int64s(values ...any) []*int64 {
	out := make([]*int64, len(values))
	for i, value := range values {
		if value != nil {
			v := int64(value.(int))
			out[i] = &v
		}
	}
	return out
}

// RunConformance checks that target's server speaks the protocol: the
// handshake, calls that span batches, NULLs, the wanted subset of several
// values, user errors, and definition validation.
func RunConformance(t *testing.T, target Target) {
	require.Less(t, target.Client.Config().MaxBatchRows, int64(ConformanceRows), "a conformance call must span input batches")
	input := int64s(1, nil, -3, 4, 1<<40)

	t.Run("handshake", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, target.Client.Ready(ctx, target.Language))
		capabilities, ok := target.Client.Capabilities()
		require.True(t, ok)
		require.Contains(t, capabilities.ProtocolVersions, protocol.Version)
		require.Contains(t, capabilities.Languages, target.Language)
		require.NotZero(t, capabilities.LeaseEpoch)
	})

	t.Run("echo spans batches and keeps NULLs", func(t *testing.T) {
		got, err := call(t, target, target.Routine(t, OpEcho), input)
		require.NoError(t, err)
		require.Equal(t, [][]string{{"1", "NULL", "-3", "4", "1099511627776"}}, got)
	})

	plus1 := []string{"2", "NULL", "-2", "5", "1099511627777"}
	times2 := []string{"2", "NULL", "-6", "8", "2199023255552"}
	for _, tc := range []struct {
		want []int
		got  [][]string
	}{
		{[]int{0, 1}, [][]string{plus1, times2}},
		{[]int{1, 0}, [][]string{times2, plus1}},
		{[]int{1}, [][]string{times2}},
	} {
		t.Run(fmt.Sprintf("pair wants %v", tc.want), func(t *testing.T) {
			r := target.Routine(t, OpPair)
			r.Want = tc.want
			got, err := call(t, target, r, input)
			require.NoError(t, err)
			require.Equal(t, tc.got, got)
		})
	}

	t.Run("user error then recovery", func(t *testing.T) {
		_, err := call(t, target, target.Routine(t, OpFail), input)
		require.ErrorContains(t, err, target.Language+" udf: worker error:")
		got, err := call(t, target, target.Routine(t, OpEcho), int64s(9))
		require.NoError(t, err)
		require.Equal(t, [][]string{{"9"}}, got)
	})

	t.Run("definition validation", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		r := target.Routine(t, OpEcho)
		require.NoError(t, target.Client.ValidateDefinition(ctx, r.FunctionRef.AccountID, r, r.ArtifactBlob))
		r = target.Routine(t, OpInvalid)
		err := target.Client.ValidateDefinition(ctx, r.FunctionRef.AccountID, r, r.ArtifactBlob)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "invalid result", "a refused definition is an answer, not a protocol failure")
	})
}
