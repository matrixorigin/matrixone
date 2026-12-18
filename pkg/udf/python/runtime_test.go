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

package python

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote"
)

const testSource = "def add(ctx, value): return value"

func testEnvironmentDigest() string {
	digest, _ := udf.PythonEnvironmentDigest()
	return digest
}

// testFingerprint is the definition fingerprint of add(BIGINT) with these
// returns, mode and NULL policy.
func testFingerprint(t *testing.T, mode, nullPolicy string, returns []types.Type) string {
	t.Helper()
	argument, err := NewTypeDescriptor(types.T_int64.ToType())
	require.NoError(t, err)
	descriptors := make([]TypeDescriptor, len(returns))
	for i, typ := range returns {
		descriptors[i], err = NewTypeDescriptor(typ)
		require.NoError(t, err)
	}
	fingerprint, err := DefinitionFingerprint(
		udf.PythonDefinitionSchemaVersion, "add", mode, nullPolicy,
		udf.PythonABIContract, udf.PythonAdapterVersion,
		udf.PythonInlineArtifactDigest("add", testSource), testEnvironmentDigest(),
		udf.PythonSDKVersion, []TypeDescriptor{argument}, descriptors,
	)
	require.NoError(t, err)
	return fingerprint
}

func validInvocation(t *testing.T) *udf.Invocation {
	return &udf.Invocation{
		FunctionRef: udf.FunctionRef{
			AccountID: 1, DatabaseID: 2, FunctionID: 3, Revision: 1, NamespaceVersion: 1,
		},
		Language:                udf.LanguagePython,
		Handler:                 "add",
		Source:                  testSource,
		Args:                    []types.Type{types.T_int64.ToType()},
		ReturnType:              types.T_int64.ToType(),
		Mode:                    ModeScalar,
		NullPolicy:              NullCallHandler,
		ABIContract:             udf.PythonABIContract,
		AdapterVersion:          udf.PythonAdapterVersion,
		SDKVersion:              udf.PythonSDKVersion,
		DefinitionSchemaVersion: udf.PythonDefinitionSchemaVersion,
		ArtifactDigest:          udf.PythonInlineArtifactDigest("add", testSource),
		EnvironmentDigest:       testEnvironmentDigest(),
		DefinitionFingerprint:   testFingerprint(t, ModeScalar, NullCallHandler, []types.Type{types.T_int64.ToType()}),
		CallsiteID:              "python/test",
		MayError:                true,
		SecurityMode:            "INVOKER",
	}
}

func validDefinition(t *testing.T) *udf.RoutineDefinition {
	invocation := validInvocation(t)
	return &udf.RoutineDefinition{
		Language:                invocation.Language,
		AccountID:               invocation.FunctionRef.AccountID,
		Handler:                 invocation.Handler,
		Source:                  invocation.Source,
		Args:                    append([]types.Type(nil), invocation.Args...),
		ReturnType:              invocation.ReturnType,
		Mode:                    invocation.Mode,
		NullPolicy:              invocation.NullPolicy,
		ABIContract:             invocation.ABIContract,
		AdapterVersion:          invocation.AdapterVersion,
		SDKVersion:              invocation.SDKVersion,
		DefinitionSchemaVersion: invocation.DefinitionSchemaVersion,
		ArtifactDigest:          invocation.ArtifactDigest,
		EnvironmentDigest:       invocation.EnvironmentDigest,
		DefinitionFingerprint:   invocation.DefinitionFingerprint,
	}
}

func TestInvocationRoutineIsTheRemoteCall(t *testing.T) {
	invocation := validInvocation(t)
	routine, err := invocationRoutine(invocation)
	require.NoError(t, err)
	require.Equal(t, udf.LanguagePython, routine.Language)
	require.Equal(t, invocation.FunctionRef, routine.FunctionRef)
	require.Equal(t, []int{0}, routine.Want)
	require.Equal(t, remote.Artifact{Name: "add", Digest: invocation.ArtifactDigest}, routine.Artifact)
	require.Equal(t, testSource, routine.ArtifactBlob)
	require.Equal(t, invocation.DefinitionFingerprint, routine.DefinitionFingerprint)
	var object map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(routine.Definition, &object))
	require.Len(t, object, 8)
	for _, key := range []string{"handler", "mode", "abi_contract", "adapter_version", "sdk_version",
		"definition_schema_version", "artifact_digest", "environment_digest"} {
		require.Contains(t, object, key)
	}

	// Value k of a routine that returns several is output k-1 of every value.
	several := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_int64.ToType()}
	invocation.ReturnTypes, invocation.ValueIndex, invocation.ReturnType = several, 3, several[2]
	invocation.DefinitionFingerprint = testFingerprint(t, ModeScalar, NullCallHandler, several)
	routine, err = invocationRoutine(invocation)
	require.NoError(t, err)
	require.Equal(t, []int{2}, routine.Want)
	require.Equal(t, several, routine.Returns)
}

func TestInvocationRoutineRejectsUnfrozenContracts(t *testing.T) {
	several := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}
	for _, tc := range []struct {
		name   string
		mutate func(*udf.Invocation)
	}{
		{"language", func(i *udf.Invocation) { i.Language = "PYTHON" }},
		{"empty handler", func(i *udf.Invocation) { i.Handler = "" }},
		{"external handler", func(i *udf.Invocation) { i.Handler = "package:handler" }},
		{"unsupported mode", func(i *udf.Invocation) { i.Mode = "BATCH" }},
		{"must be allowed to error", func(i *udf.Invocation) { i.MayError = false }},
		{"unsupported security mode", func(i *udf.Invocation) { i.SecurityMode = "DEFINER" }},
		{"leakproof", func(i *udf.Invocation) { i.Leakproof = true }},
		{"unsupported null policy", func(i *udf.Invocation) { i.NullPolicy = "STRICT" }},
		{"unsupported ABI", func(i *udf.Invocation) { i.ABIContract = "PYTHON_NATIVE" }},
		{"unsupported adapter", func(i *udf.Invocation) { i.AdapterVersion = "future" }},
		{"unsupported SDK", func(i *udf.Invocation) { i.SDKVersion = "future" }},
		{"unsupported schema", func(i *udf.Invocation) { i.DefinitionSchemaVersion++ }},
		{"malformed artifact digest", func(i *udf.Invocation) { i.ArtifactDigest = "bad" }},
		{"environment digest mismatch", func(i *udf.Invocation) { i.EnvironmentDigest = strings.Repeat("d", 64) }},
		{"malformed definition fingerprint", func(i *udf.Invocation) { i.DefinitionFingerprint = "bad" }},
		{"fingerprint does not bind the definition", func(i *udf.Invocation) { i.DefinitionFingerprint = strings.Repeat("b", 64) }},
		{"fingerprint of another mode", func(i *udf.Invocation) { i.Mode = ModeVector }},
		{"unsupported argument type", func(i *udf.Invocation) { i.Args[0] = types.T_any.ToType() }},
		{"unsupported return type", func(i *udf.Invocation) { i.ReturnType = types.T_any.ToType() }},
		{"value of a one-value routine", func(i *udf.Invocation) { i.ValueIndex = 1 }},
		{"value out of range", func(i *udf.Invocation) { i.ReturnTypes, i.ValueIndex = several, 3 }},
		{"no value selected", func(i *udf.Invocation) { i.ReturnTypes, i.ValueIndex = several, 0 }},
		{"result type is not the value's", func(i *udf.Invocation) { i.ReturnTypes, i.ValueIndex = several, 2 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invocation := validInvocation(t)
			tc.mutate(invocation)
			_, err := invocationRoutine(invocation)
			require.Error(t, err)
		})
	}
}

func TestLanguageChecksTheArtifact(t *testing.T) {
	artifact := remote.Artifact{Name: "add", Digest: udf.PythonInlineArtifactDigest("add", testSource)}
	require.NoError(t, language{}.CheckArtifact(artifact, testSource))
	require.ErrorContains(t, language{}.CheckArtifact(artifact, "def add(ctx, value): return 0"), "digest does not match")
	require.ErrorContains(t, language{}.CheckArtifact(artifact, string([]byte{0xff})), "not valid UTF-8")
	require.ErrorContains(t, language{}.CheckArtifact(artifact, ""), "empty")
	oversized := strings.Repeat("x", int(DefaultMaxArtifactBytes)+1)
	require.ErrorContains(t, language{}.CheckArtifact(remote.Artifact{Name: "add", Digest: udf.PythonInlineArtifactDigest("add", oversized)}, oversized),
		"Python artifact exceeds")
}

func TestLanguageChecksTheWorkerCapabilities(t *testing.T) {
	current := languageCapabilities{
		DefinitionSchemaVersions: []int{udf.PythonDefinitionSchemaVersion},
		ABIContract:              udf.PythonABIContract,
		AdapterVersion:           udf.PythonAdapterVersion,
		SDKVersion:               udf.PythonSDKVersion,
		Modes:                    []string{ModeScalar, ModeVector},
		NullPolicies:             []string{NullCallHandler, NullReturnNull},
	}
	encode := func(value languageCapabilities) json.RawMessage {
		raw, err := json.Marshal(value)
		require.NoError(t, err)
		return raw
	}
	require.NoError(t, language{}.CheckCapabilities(encode(current)))
	for _, tc := range []struct {
		name   string
		mutate func(*languageCapabilities)
		want   string
	}{
		{"schema version", func(c *languageCapabilities) { c.DefinitionSchemaVersions = []int{2} }, "contract does not match"},
		{"ABI", func(c *languageCapabilities) { c.ABIContract = "future" }, "contract does not match"},
		{"SDK", func(c *languageCapabilities) { c.SDKVersion = "future" }, "contract does not match"},
		{"modes", func(c *languageCapabilities) { c.Modes = []string{ModeScalar} }, "capability set does not match"},
		{"NULL policies", func(c *languageCapabilities) { c.NullPolicies = nil }, "capability set does not match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			value := current
			tc.mutate(&value)
			require.ErrorContains(t, language{}.CheckCapabilities(encode(value)), tc.want)
		})
	}
	require.ErrorContains(t, language{}.CheckCapabilities(json.RawMessage(`{"future":1}`)), "decode worker capabilities")
}

func TestRuntimeGate(t *testing.T) {
	disabled, err := NewInlineRuntime(ClientConfig{})
	require.NoError(t, err)
	require.Nil(t, disabled.Client())
	require.NoError(t, disabled.Close())
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	require.ErrorContains(t, disabled.CheckLanguageReady(ctx, udf.LanguagePython), "runtime is disabled")
	require.ErrorContains(t, disabled.Execute(ctx, validInvocation(t), nil, nil), "runtime is disabled")
	require.ErrorContains(t, disabled.ValidateDefinition(ctx, validDefinition(t)), "runtime is disabled")
	snapshot := disabled.StatusSnapshot(ctx, udf.LanguagePython)
	require.Equal(t, udf.RuntimeStatusDisabled, snapshot.ErrorClass)
	require.Equal(t, udf.RuntimeStatusInvalid, disabled.StatusSnapshot(ctx, "sql").ErrorClass)

	// NewRuntime refuses this configuration; the gate still fails closed.
	unisolated := &Runtime{cfg: ClientConfig{Enabled: true, ServerAddress: "127.0.0.1:1"}}
	require.ErrorContains(t, unisolated.ValidateDefinition(ctx, validDefinition(t)), "explicit unisolated opt-in")
	snapshot = unisolated.StatusSnapshot(ctx, udf.LanguagePython)
	require.Equal(t, udf.RuntimeStatusNotAllowed, snapshot.ErrorClass)
	require.Equal(t, udf.RuntimeStatusReasonUnisolatedNotAllowed, snapshot.Reason)

	_, err = NewRuntime(ClientConfig{Enabled: true, AllowUnisolated: true, ServerAddress: "127.0.0.1:1"}, nil)
	require.ErrorContains(t, err, "artifact resolver is not configured")
}

func TestRuntimeStatusOfAnUnreachableOrClosedWorker(t *testing.T) {
	runtime, err := NewInlineRuntime(ClientConfig{
		Enabled: true, AllowUnisolated: true, ServerAddress: "127.0.0.1:1", RequestTimeout: time.Second,
	})
	require.NoError(t, err)
	snapshot := runtime.StatusSnapshot(context.Background(), udf.LanguagePython)
	require.False(t, snapshot.Ready)
	require.Equal(t, udf.RuntimeStatusUnavailable, snapshot.ErrorClass)
	require.Equal(t, udf.RuntimeStatusReasonWorkerUnavailable, snapshot.Reason)
	require.NoError(t, runtime.Close())
	snapshot = runtime.StatusSnapshot(context.Background(), udf.LanguagePython)
	require.Equal(t, udf.RuntimeStatusClosed, snapshot.ErrorClass)
	require.Equal(t, udf.RuntimeStatusReasonRuntimeClosed, snapshot.Reason)
}

func TestValidateDefinitionRejectsMalformedDefinitionsBeforeRPC(t *testing.T) {
	runtime, err := NewInlineRuntime(ClientConfig{
		Enabled: true, AllowUnisolated: true, ServerAddress: "127.0.0.1:1", RequestTimeout: time.Second,
	})
	require.NoError(t, err)
	defer runtime.Close()
	require.ErrorContains(t, runtime.ValidateDefinition(context.Background(), nil), "nil Python routine definition")
	for _, tc := range []struct {
		name   string
		mutate func(*udf.RoutineDefinition)
	}{
		{"unsupported language", func(d *udf.RoutineDefinition) { d.Language = "sql" }},
		{"empty handler", func(d *udf.RoutineDefinition) { d.Handler = "  " }},
		{"external handler", func(d *udf.RoutineDefinition) { d.Handler = "module:handler" }},
		{"unsupported schema", func(d *udf.RoutineDefinition) { d.DefinitionSchemaVersion++ }},
		{"unsupported ABI", func(d *udf.RoutineDefinition) { d.ABIContract = "future" }},
		{"unsupported adapter", func(d *udf.RoutineDefinition) { d.AdapterVersion = "future" }},
		{"unsupported SDK", func(d *udf.RoutineDefinition) { d.SDKVersion = "future" }},
		{"unsupported mode", func(d *udf.RoutineDefinition) { d.Mode = "BATCH" }},
		{"unsupported NULL policy", func(d *udf.RoutineDefinition) { d.NullPolicy = "STRICT" }},
		{"invalid artifact digest", func(d *udf.RoutineDefinition) { d.ArtifactDigest = "invalid" }},
		{"environment digest mismatch", func(d *udf.RoutineDefinition) { d.EnvironmentDigest = strings.Repeat("a", 64) }},
		{"invalid fingerprint", func(d *udf.RoutineDefinition) { d.DefinitionFingerprint = "invalid" }},
		{"unsupported argument descriptor", func(d *udf.RoutineDefinition) { d.Args[0] = types.T_any.ToType() }},
		{"unsupported return descriptor", func(d *udf.RoutineDefinition) { d.ReturnType = types.T_any.ToType() }},
		{"fingerprint does not bind definition", func(d *udf.RoutineDefinition) { d.Mode = ModeVector }},
		{"source does not match its digest", func(d *udf.RoutineDefinition) { d.Source = "def add(ctx, value): return 0" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			definition := validDefinition(t)
			tc.mutate(definition)
			// Nothing listens at the address: an error naming the routine
			// version shows the definition was refused before any RPC.
			require.ErrorContains(t, runtime.ValidateDefinition(context.Background(), definition), "UNSUPPORTED_ROUTINE_VERSION")
		})
	}
	require.Zero(t, runtime.Client().Stats().LeaseEpoch)
}
