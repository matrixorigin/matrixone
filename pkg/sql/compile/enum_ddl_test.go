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

package compile

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

// cancelOnContextCheck uses a real canceled context while letting the test
// deterministically place that cancellation during a long pure scan.
type cancelOnContextCheck struct {
	context.Context
	cancel context.CancelFunc
	checks atomic.Int32
}

func (ctx *cancelOnContextCheck) Err() error {
	if ctx.checks.Add(1) == 8 {
		ctx.cancel()
	}
	return ctx.Context.Err()
}

func TestValidateEnumDomainsCancellation(t *testing.T) {
	const memberCount = types.MaxEnumLen
	members := make([]string, memberCount)
	for i := range members {
		members[i] = "a"
	}
	payload, encoding, err := types.EncodeEnumMembers(members)
	require.NoError(t, err)
	column := &plan.ColDef{Name: "e", Typ: plan.Type{
		Id: int32(types.T_enum), Enumvalues: payload, EnumEncoding: encoding, EnumCollation: types.EnumCollationUTF8Bin,
	}}

	t.Run("before decoding", func(t *testing.T) {
		c := NewMockCompile(t)
		ctx, cancel := context.WithCancel(context.Background())
		c.proc.Base.GetContextBase().BuildQueryCtx(ctx)
		cancel()
		bad := *column
		bad.Typ.Enumvalues = "invalid framing"
		err := c.validateEnumSetDomains([]*plan.ColDef{&bad})
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("during key scan", func(t *testing.T) {
		c := NewMockCompile(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		c.proc.ReplaceTopCtx(&cancelOnContextCheck{Context: ctx, cancel: cancel})
		resolvedMode := false
		c.proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
			resolvedMode = true
			return "", nil
		})
		err := c.validateEnumSetDomains([]*plan.ColDef{column})
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, resolvedMode, "cancel before the Note scan must stop domain processing")
	})

	for _, cancelDuringNotes := range []bool{false, true} {
		name := "notes complete"
		if cancelDuringNotes {
			name = "during Note scan"
		}
		t.Run(name, func(t *testing.T) {
			c := NewMockCompile(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			c.proc.ReplaceTopCtx(ctx)
			c.proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
				if cancelDuringNotes {
					cancel()
				}
				return "", nil
			})
			batch := process.NewWarningDiagnosticBatch(0, true, process.NewWarningDiagnosticBudget(0))
			c.warningBatch.Store(batch)
			err := c.validateEnumSetDomains([]*plan.ColDef{column})
			total, _, _, _, _ := batch.Take()
			if cancelDuringNotes {
				require.ErrorIs(t, err, context.Canceled)
				require.Less(t, total, uint64(memberCount-1))
			} else {
				require.NoError(t, err)
				require.EqualValues(t, memberCount-1, total)
			}
		})
	}
}
