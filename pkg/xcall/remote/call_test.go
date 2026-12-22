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

package remote

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
)

// callTestInput is a BIGINT input of rows rows and a result for it.
func callTestInput(t *testing.T, rows int) ([]*vector.Vector, []vector.FunctionResultWrapper, *mpool.MPool) {
	t.Helper()
	mp := mpool.MustNewZeroNoFixed()
	input, err := vector.NewConstFixed(types.T_int64.ToType(), int64(7), rows, mp)
	require.NoError(t, err)
	result := vector.NewFunctionResultWrapper(types.T_int64.ToType(), mp)
	t.Cleanup(func() {
		input.Free(mp)
		result.Free()
		mpool.DeleteMPool(mp)
	})
	return []*vector.Vector{input}, []vector.FunctionResultWrapper{result}, mp
}

func TestRoutineValidation(t *testing.T) {
	require.NoError(t, validRoutine().validateCall())
	require.NoError(t, validStatement().validate(validRoutine()))
	for _, tc := range []struct {
		name   string
		mutate func(*Routine)
	}{
		{"no language", func(r *Routine) { r.Language = "" }},
		{"no return type", func(r *Routine) { r.Returns = nil }},
		{"malformed fingerprint", func(r *Routine) { r.DefinitionFingerprint = "bad" }},
		{"no definition object", func(r *Routine) { r.Definition = nil }},
		{"definition is not JSON", func(r *Routine) { r.Definition = json.RawMessage("{") }},
		{"artifact without name", func(r *Routine) { r.Artifact.Name = "" }},
		{"malformed artifact digest", func(r *Routine) { r.Artifact.Digest = "bad" }},
		{"invalid function identity", func(r *Routine) { r.FunctionRef.FunctionID = 0 }},
		{"wants no value", func(r *Routine) { r.Want = nil }},
		{"wants a value it does not return", func(r *Routine) { r.Want = []int{1} }},
		{"wants a negative value", func(r *Routine) { r.Want = []int{-1} }},
		{"wants a value twice", func(r *Routine) {
			r.Returns = append(r.Returns, types.T_int64.ToType())
			r.Want = []int{1, 1}
		}},
		{"empty callsite", func(r *Routine) { r.CallsiteID = "" }},
		{"oversized callsite", func(r *Routine) { r.CallsiteID = strings.Repeat("x", 257) }},
		{"control character callsite", func(r *Routine) { r.CallsiteID = "bad\nsite" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := validRoutine()
			tc.mutate(r)
			require.Error(t, r.validateCall())
		})
	}
	for _, tc := range []struct {
		name   string
		mutate func(*Statement)
	}{
		{"no statement context", func(s *Statement) { s.StatementContext = nil }},
		{"invalid statement context", func(s *Statement) { s.StatementContext.TimezoneKind = "UNKNOWN" }},
		{"no security frame", func(s *Statement) { s.SecurityFrame = nil }},
		{"changed security principal", func(s *Statement) { s.SecurityFrame.EffectiveUserID = 8 }},
		{"security mode mismatch", func(s *Statement) { s.SecurityFrame.Mode = "DEFINER" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := validStatement()
			tc.mutate(s)
			require.Error(t, s.validate(validRoutine()))
		})
	}
}

func TestValidateInputs(t *testing.T) {
	mp := mpool.MustNewZeroNoFixed()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	args := []types.Type{types.T_int64.ToType()}
	flat := func(typ types.Type, values ...int64) *vector.Vector {
		vec := vector.NewVec(typ, mp)
		for _, value := range values {
			if typ.Oid == types.T_int64 {
				require.NoError(t, vector.AppendFixed(vec, value, false, mp))
			} else {
				require.NoError(t, vector.AppendFixed(vec, float64(value), false, mp))
			}
		}
		t.Cleanup(func() { vec.Free(mp) })
		return vec
	}
	constant, err := vector.NewConstFixed(types.T_int64.ToType(), int64(7), 2, mp)
	require.NoError(t, err)
	t.Cleanup(func() { constant.Free(mp) })

	require.NoError(t, validateInputs([]*vector.Vector{flat(args[0], 1, 2)}, args, 2))
	require.NoError(t, validateInputs([]*vector.Vector{constant}, args, 2), "a CONST input has one row")
	require.NoError(t, validateInputs([]*vector.Vector{nil}, args, 0), "an empty call has no backing")
	require.ErrorContains(t, validateInputs([]*vector.Vector{flat(types.T_int32.ToType())}, args, 0),
		"does not match the frozen argument type", "a zero-row input still has the argument type")
	require.ErrorContains(t, validateInputs([]*vector.Vector{nil}, args, 2), "has no backing vector")
	require.ErrorContains(t, validateInputs([]*vector.Vector{flat(types.T_float64.ToType(), 1, 2)}, args, 2), "does not match")
	require.ErrorContains(t, validateInputs([]*vector.Vector{flat(args[0], 1)}, args, 2), "expected at least 2")
	require.ErrorContains(t, validateInputs(nil, args, 2), "invalid input shape")
	require.ErrorContains(t, validateInputs([]*vector.Vector{constant}, args, -1), "invalid input shape")
}

func TestValidateInvocationBudgetRejectsBeforeOpen(t *testing.T) {
	i64 := types.T_int64.ToType()
	require.NoError(t, validateInvocationBudget(executionBudget{
		rows: 2, maxRows: 2, resultTypes: []types.Type{i64}, maxResultBytes: 32,
	}))
	require.ErrorContains(t, validateInvocationBudget(executionBudget{
		rows: 3, maxRows: 2, resultTypes: []types.Type{i64}, maxResultBytes: 32,
	}), "invocation has 3 rows")
	// Two BIGINT values and their validity bitmap need 17 bytes: rejected
	// before OpenInvocation rather than after user code runs.
	require.NoError(t, validateInvocationBudget(executionBudget{
		rows: 2, maxRows: 2, resultTypes: []types.Type{i64}, maxResultBytes: 17,
	}))
	require.ErrorContains(t, validateInvocationBudget(executionBudget{
		rows: 2, maxRows: 2, resultTypes: []types.Type{i64}, maxResultBytes: 16,
	}), "result reservation")
	// Every wanted output reserves its own result.
	require.ErrorContains(t, validateInvocationBudget(executionBudget{
		rows: 2, maxRows: 2, resultTypes: []types.Type{i64, i64}, maxResultBytes: 33,
	}), "result reservation")
	require.NoError(t, validateInvocationBudget(executionBudget{
		rows: 2, maxRows: 2, resultTypes: []types.Type{i64, i64}, maxResultBytes: 34,
	}))
}

func TestValidateCapabilities(t *testing.T) {
	client := newTestClient(t, Config{}, nil)
	defer client.Close()
	require.NoError(t, client.validateCapabilities(currentTestCapabilities()))
	larger := currentTestCapabilities()
	larger.MaxHandlerProcesses, larger.MaxAccountHandlerProcesses, larger.MaxOwnerHandlerProcesses = 64, 64, 32
	require.NoError(t, client.validateCapabilities(larger), "a server sized to its CPUs")
	for _, tc := range []struct {
		name   string
		mutate func(*Capabilities)
		want   string
	}{
		{"version 1 server", func(c *Capabilities) { c.ProtocolVersions = []int{1} }, "upgrade the UDF workers before the CNs"},
		{"no server lease", func(c *Capabilities) { c.LeaseEpoch = 0 }, "contract does not match"},
		{"group identity", func(c *Capabilities) { c.GroupIdentityContract = "" }, "contract does not match"},
		{"no handlers", func(c *Capabilities) { c.MaxHandlerProcesses = 0 }, "contract does not match"},
		{"account above H", func(c *Capabilities) { c.MaxAccountHandlerProcesses = c.MaxHandlerProcesses + 1 }, "contract does not match"},
		{"owner above account", func(c *Capabilities) { c.MaxOwnerHandlerProcesses = c.MaxAccountHandlerProcesses + 1 }, "contract does not match"},
		{"window", func(c *Capabilities) { c.WindowBatches = 2 }, "contract does not match"},
		{"language not served", func(c *Capabilities) { c.Languages = map[string]json.RawMessage{"other": nil} }, `does not serve language "test"`},
		{"language contract", func(c *Capabilities) {
			c.Languages = map[string]json.RawMessage{testLanguageName: json.RawMessage(`{"contract":2}`)}
		}, "capability set does not match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capabilities := currentTestCapabilities()
			tc.mutate(&capabilities)
			require.ErrorContains(t, client.validateCapabilities(capabilities), tc.want)
		})
	}
}

func TestNewClientRequiresServedLanguages(t *testing.T) {
	_, err := NewClient(Config{ServerAddress: "127.0.0.1:1"}, nil)
	require.ErrorContains(t, err, "serves no language")
	_, err = NewClient(Config{ServerAddress: "127.0.0.1:1"}, nil, testLanguage{}, testLanguage{})
	require.ErrorContains(t, err, "repeated language")
	_, err = NewClient(Config{}, nil, testLanguage{})
	require.ErrorContains(t, err, "server address")
	client := newTestClient(t, Config{}, nil)
	defer client.Close()
	require.ErrorContains(t, client.Ready(context.Background(), "python"), `does not serve language "python"`)
}

func TestCallValidatesIdentityBeforeResolvingArtifact(t *testing.T) {
	resolver := &recordingArtifactResolver{source: testArtifactSource}
	client := newTestClient(t, Config{}, resolver)
	defer client.Close()
	inputs, outputs, mp := callTestInput(t, 1)

	r := validRoutine()
	r.ArtifactBlob = ""
	r.FunctionRef.FunctionID = 0
	require.ErrorContains(t, client.Call(context.Background(), r, validStatement(), validTuple(), inputs, 1, outputs, mp),
		"incomplete UDF FunctionRef")
	tuple := validTuple()
	tuple.AccountID++
	require.ErrorContains(t, client.Call(context.Background(), validRoutineWithoutBlob(), validStatement(), tuple, inputs, 1, outputs, mp),
		"account does not match")
	require.Zero(t, resolver.calls, "a malformed plan must not probe an account-scoped artifact")
}

func validRoutineWithoutBlob() *Routine {
	r := validRoutine()
	r.ArtifactBlob = ""
	return r
}

func TestCallRefusesAnArtifactFromThePlan(t *testing.T) {
	resolver := &recordingArtifactResolver{source: testArtifactSource}
	client := newTestClient(t, Config{}, resolver)
	defer client.Close()
	inputs, outputs, mp := callTestInput(t, 1)
	require.ErrorContains(t, client.Call(context.Background(), validRoutine(), validStatement(), validTuple(), inputs, 1, outputs, mp),
		"carries its artifact")
	require.Zero(t, resolver.calls)

	inline := newTestClient(t, Config{}, nil)
	defer inline.Close()
	require.ErrorContains(t, inline.Call(context.Background(), validRoutineWithoutBlob(), validStatement(), validTuple(), inputs, 1, outputs, mp),
		"resolver is not configured")
}

func TestCallRejectsSaturatedInvocationBeforeArtifactResolution(t *testing.T) {
	resolver := &recordingArtifactResolver{}
	client := newTestClient(t, Config{MaxActiveInvocations: 1}, resolver)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	release, err := client.reserveInvocationSlot()
	require.NoError(t, err)
	defer release()
	inputs, outputs, mp := callTestInput(t, 1)

	call := func() error {
		return client.Call(t.Context(), validRoutineWithoutBlob(), validStatement(), validTuple(), inputs, 1, outputs, mp)
	}
	require.ErrorContains(t, call(), "active invocation slots are full")
	require.Zero(t, resolver.calls)
	release()
	// The resolver returns no source: the language's artifact check fails.
	require.ErrorContains(t, call(), "test artifact is empty")
	require.Equal(t, 1, resolver.calls)
	stats := client.Stats()
	require.Zero(t, stats.ActiveInvocations, "artifact validation failure releases the slot")
	require.Zero(t, stats.LedgerEntries, "preparation never publishes a protocol identity")
}

func TestCallResolvesArtifactAfterValidation(t *testing.T) {
	resolver := &recordingArtifactResolver{source: testArtifactSource}
	client := newTestClient(t, Config{RequestTimeout: time.Second}, resolver)
	defer client.Close()
	inputs, outputs, mp := callTestInput(t, 1)
	r := validRoutineWithoutBlob()

	// Nothing listens at the address: the call fails at the handshake, after
	// the artifact is resolved.
	require.Error(t, client.Call(context.Background(), r, validStatement(), validTuple(), inputs, 1, outputs, mp))
	require.Equal(t, 1, resolver.calls)
	require.Equal(t, uint64(1), resolver.account)
	require.Equal(t, "echo", resolver.handler)
	require.Equal(t, r.Artifact.Digest, resolver.digest)

	// An empty call sends nothing and resolves nothing.
	require.NoError(t, client.Call(context.Background(), r, validStatement(), validTuple(), inputs, 0, outputs, mp))
	require.Equal(t, 1, resolver.calls)
	require.Zero(t, outputs[0].GetResultVector().Length())
}

func TestCallChecksItsOutputs(t *testing.T) {
	client := newTestClient(t, Config{}, nil)
	defer client.Close()
	inputs, outputs, mp := callTestInput(t, 1)
	r := validRoutine()
	r.Returns = append(r.Returns, types.T_int64.ToType())
	r.Want = []int{0, 1}
	require.ErrorContains(t, client.Call(context.Background(), r, validStatement(), validTuple(), inputs, 1, outputs, mp),
		"wants 2 values but has 1 outputs")
	require.ErrorContains(t, client.Call(context.Background(), validRoutine(), validStatement(), validTuple(), inputs, 1, nil, mp),
		"no output")
	r = validRoutine()
	r.Language = "python"
	require.ErrorContains(t, client.Call(context.Background(), r, validStatement(), validTuple(), inputs, 1, outputs, mp),
		`does not serve language "python"`)
}

func TestValidateDefinitionBoundsArtifactResolution(t *testing.T) {
	client := newTestClient(t, Config{RequestTimeout: 20 * time.Millisecond}, blockingArtifactResolver{})
	defer client.Close()
	done := make(chan error, 1)
	go func() { done <- client.ValidateDefinition(context.Background(), 1, validRoutineWithoutBlob(), "") }()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(500 * time.Millisecond):
		require.FailNow(t, "artifact resolution was not bounded by the request timeout")
	}
}

func TestClientCloseCancelsDefinitionResolution(t *testing.T) {
	resolver := &closeBlockingArtifactResolver{started: make(chan struct{})}
	client := newTestClient(t, Config{RequestTimeout: 30 * time.Second}, resolver)
	done := make(chan error, 1)
	go func() { done <- client.ValidateDefinition(context.Background(), 1, validRoutineWithoutBlob(), "") }()
	select {
	case <-resolver.started:
	case <-time.After(time.Second):
		require.FailNow(t, "artifact resolution did not start")
	}
	require.NoError(t, client.Close())
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		require.FailNow(t, "Close did not cancel artifact resolution")
	}
}

func TestValidateDefinitionRejectsBeforeRPC(t *testing.T) {
	client := newTestClient(t, Config{RequestTimeout: time.Second}, nil)
	defer client.Close()

	// The blob fits the artifact budget, but JSON escaping makes the
	// OpenInvocation too large for a control frame.
	blob := "echo\n#" + strings.Repeat("<", 200000)
	r := validRoutineWithoutBlob()
	r.Artifact.Digest = testArtifactDigest(r.Artifact.Name, blob)
	require.ErrorContains(t, client.ValidateDefinition(context.Background(), 1, r, blob), "cannot fit execution control")

	r = validRoutineWithoutBlob()
	require.ErrorContains(t, client.ValidateDefinition(context.Background(), 1, r, "other"), "digest does not match")
	r.Definition = nil
	require.ErrorContains(t, client.ValidateDefinition(context.Background(), 1, r, testArtifactSource), "no definition object")
	require.Nil(t, client.conn, "an invalid definition is rejected before a Flight connection opens")

	require.NoError(t, client.Close())
	require.ErrorIs(t, client.ValidateDefinition(context.Background(), 1, validRoutineWithoutBlob(), testArtifactSource), errClientClosed)
}

func TestOpenPayloadIsGeneric(t *testing.T) {
	client := newTestClient(t, Config{}, nil)
	defer client.Close()
	r := validRoutine()
	r.Returns = []types.Type{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_int64.ToType()}
	r.Want = []int{2, 0}
	args, returns, err := r.descriptors()
	require.NoError(t, err)
	open, err := marshalOpenInvocation(validTuple(), client.openPayload(r, validStatement(), r.FunctionRef, args, returns, r.Want, "blob"))
	require.NoError(t, err)
	control, err := protocol.UnmarshalControl(open)
	require.NoError(t, err)
	require.Equal(t, protocol.Version, control.Version)
	var payload map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(control.Payload, &payload))
	for _, key := range []string{"handler", "mode", "source", "return", "value_index", "abi_contract"} {
		require.NotContains(t, payload, key, "version 2 has no language field at the top level")
	}
	require.JSONEq(t, `{"op":"echo"}`, string(payload["definition"]))
	require.JSONEq(t, `[2,0]`, string(payload["want"]))
	require.JSONEq(t, `"test"`, string(payload["language"]))
	require.JSONEq(t, `"blob"`, string(payload["artifact"]))
	var shipped []TypeDescriptor
	require.NoError(t, json.Unmarshal(payload["returns"], &shipped))
	require.Len(t, shipped, 3, "every value is described; want selects the shipped ones")
}
