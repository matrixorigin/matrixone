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
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
)

// Runtime is LANGUAGE PYTHON on the remote runtime. It builds and checks
// the Python definition object; the remote client, which knows no language,
// does the rest.
type Runtime struct {
	cfg    ClientConfig
	client *remote.Client // nil when the runtime is disabled
}

var (
	_ udf.Runtime                    = (*Runtime)(nil)
	_ udf.RuntimeCloser              = (*Runtime)(nil)
	_ udf.RuntimeReadiness           = (*Runtime)(nil)
	_ udf.RuntimeStatusProvider      = (*Runtime)(nil)
	_ udf.RuntimeDefinitionValidator = (*Runtime)(nil)
)

// NewRuntime returns the CN's Python runtime. Code is resolved from its
// exact account and digest before a call is sent, so a plan that carries
// source is refused.
func NewRuntime(cfg ClientConfig, artifacts ArtifactResolver) (*Runtime, error) {
	if artifacts == nil {
		return nil, udferr.Newf("RESOURCE_UNAVAILABLE: Python artifact resolver is not configured")
	}
	return newRuntime(cfg, artifacts)
}

// NewInlineRuntime returns a Python runtime whose calls carry their source,
// for tests and local development.
func NewInlineRuntime(cfg ClientConfig) (*Runtime, error) {
	return newRuntime(cfg, nil)
}

func newRuntime(cfg ClientConfig, artifacts ArtifactResolver) (*Runtime, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	r := &Runtime{cfg: cfg}
	if !cfg.Enabled {
		return r, nil
	}
	var resolver remote.ArtifactResolver
	if artifacts != nil {
		resolver = artifacts
	}
	client, err := remote.NewClient(cfg.Remote(), resolver, language{})
	if err != nil {
		return nil, err
	}
	r.client = client
	return r, nil
}

// Client is the runtime's remote client; nil when the runtime is disabled.
func (r *Runtime) Client() *remote.Client { return r.client }

func (r *Runtime) Language() string { return udf.LanguagePython }

func (r *Runtime) Close() error {
	if r.client == nil {
		return nil
	}
	return r.client.Close()
}

// gate refuses a call while the runtime is disabled: the Python worker is
// an unisolated development adapter until the sandbox is deployed.
func (r *Runtime) gate() error {
	if !r.cfg.Enabled {
		return udferr.Newf("RESOURCE_UNAVAILABLE: Python UDF runtime is disabled")
	}
	if !r.cfg.AllowUnisolated {
		return udferr.Newf("RESOURCE_UNAVAILABLE: Python UDF runtime requires explicit unisolated opt-in")
	}
	if r.client == nil {
		return udferr.Newf("RESOURCE_UNAVAILABLE: Python UDF runtime is disabled")
	}
	return nil
}

func (r *Runtime) Execute(ctx context.Context, invocation *udf.Invocation, result vector.FunctionResultWrapper, mp *mpool.MPool) error {
	if err := r.gate(); err != nil {
		return err
	}
	if invocation == nil || result == nil || mp == nil {
		return udferr.Newf("python udf: nil invocation, result, or memory pool")
	}
	routine, err := invocationRoutine(invocation)
	if err != nil {
		return err
	}
	statement := &remote.Statement{
		ID:               invocation.Tuple.StatementID,
		Context:          invocation.Context,
		StatementContext: invocation.StatementContext,
		SecurityFrame:    invocation.SecurityFrame,
	}
	return r.client.Call(ctx, routine, statement, invocation.Tuple, invocation.Inputs, invocation.Length,
		[]vector.FunctionResultWrapper{result}, mp)
}

// CloseGroup tells the worker that an execution group has ended. It never
// blocks; see remote.Client.CloseGroup.
func (r *Runtime) CloseGroup(language string, accountID uint64, groupID string) {
	if language != udf.LanguagePython || r.client == nil {
		return
	}
	r.client.CloseGroup(accountID, groupID)
}

func (r *Runtime) CheckLanguageReady(ctx context.Context, language string) error {
	if language != udf.LanguagePython {
		return udferr.Newf("python udf: unsupported readiness language %q", language)
	}
	if err := r.gate(); err != nil {
		return err
	}
	return r.client.Ready(ctx, language)
}

// StatusSnapshot is the control-plane view of the runtime. It runs the
// handshake that gates a call, and takes no slot, handler or ledger entry.
func (r *Runtime) StatusSnapshot(ctx context.Context, language string) udf.RuntimeStatusSnapshot {
	if ctx == nil {
		ctx = context.Background()
	}
	snapshot := udf.RuntimeStatusSnapshot{
		Language:        language,
		Enabled:         r.cfg.Enabled,
		AllowUnisolated: r.cfg.AllowUnisolated,
	}
	switch {
	case language != udf.LanguagePython:
		snapshot.ErrorClass, snapshot.Reason = udf.RuntimeStatusInvalid, udf.RuntimeStatusReasonInvalidLanguage
		return snapshot
	case !r.cfg.Enabled:
		snapshot.ErrorClass, snapshot.Reason = udf.RuntimeStatusDisabled, udf.RuntimeStatusReasonRuntimeDisabled
		return snapshot
	case !r.cfg.AllowUnisolated:
		snapshot.ErrorClass, snapshot.Reason = udf.RuntimeStatusNotAllowed, udf.RuntimeStatusReasonUnisolatedNotAllowed
		return snapshot
	case r.client == nil:
		snapshot.ErrorClass, snapshot.Reason = udf.RuntimeStatusDisabled, udf.RuntimeStatusReasonRuntimeDisabled
		return snapshot
	}
	err := r.CheckLanguageReady(ctx, language)
	capability, ready := r.client.Capabilities()
	if capability.LeaseEpoch != 0 {
		snapshot.ProtocolVersion = int32(protocol.Version)
		snapshot.PlanContractVersion = int32(capability.PlanContractVersion)
		snapshot.TypeDescriptorContract = capability.TypeDescriptorContract
		snapshot.TimezoneDatabaseVersion = capability.TimezoneDatabaseVersion
		snapshot.WindowBatches = int32(capability.WindowBatches)
		snapshot.CumulativeAck = capability.CumulativeAck
		snapshot.MaxExecutionFrameBytes = capability.MaxExecutionFrameBytes
		snapshot.MaxHandlerProcesses = int32(capability.MaxHandlerProcesses)
		snapshot.MaxAccountHandlerProcesses = int32(capability.MaxAccountHandlerProcesses)
		snapshot.MaxOwnerHandlerProcesses = int32(capability.MaxOwnerHandlerProcesses)
		snapshot.LeaseEpoch = capability.LeaseEpoch
		if python, decodeErr := decodeLanguageCapabilities(capability.Languages[udf.LanguagePython]); decodeErr == nil {
			snapshot.ABIContract = python.ABIContract
			snapshot.AdapterVersion = python.AdapterVersion
			snapshot.SDKVersion = python.SDKVersion
			if slices.Contains(python.DefinitionSchemaVersions, udf.PythonDefinitionSchemaVersion) {
				snapshot.DefinitionSchemaVersion = int32(udf.PythonDefinitionSchemaVersion)
			}
			snapshot.Modes = append([]string(nil), python.Modes...)
			snapshot.NullPolicies = append([]string(nil), python.NullPolicies...)
		}
	}
	stats := r.client.Stats()
	snapshot.ActiveInvocations = int32(stats.ActiveInvocations)
	snapshot.MaxActiveInvocations = int32(stats.ActiveLimit)
	snapshot.WaitingForResultBytes = int32(stats.WaitingForResultBytes)
	if err == nil && ready {
		if pool, poolErr := r.client.ServerStatus(ctx); poolErr == nil {
			snapshot.Pool = udf.RuntimePoolStatus{
				ChildrenSpawned: pool.ChildrenSpawned,
				ReusedCalls:     pool.ReusedCalls,
				IdleChildren:    pool.IdleChildren,
				ActiveChildren:  pool.ActiveChildren,
				PinnedChildren:  pool.PinnedChildren,
				ResidentBytes:   pool.ResidentBytes,
				Retirements:     maps.Clone(pool.Retirements),
			}
		}
	}
	switch {
	case err == nil && ready:
		snapshot.Ready, snapshot.Reason = true, udf.RuntimeStatusReasonReady
	case err == nil:
		snapshot.ErrorClass, snapshot.Reason = udf.RuntimeStatusUnavailable, udf.RuntimeStatusReasonWorkerUnavailable
	default:
		snapshot.ErrorClass, snapshot.Reason = classifyStatusError(err)
	}
	return snapshot
}

func classifyStatusError(err error) (string, string) {
	if err == nil {
		return "", udf.RuntimeStatusReasonReady
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return udf.RuntimeStatusTimeout, udf.RuntimeStatusReasonRequestTimeout
	}
	if remote.IsClosed(err) {
		return udf.RuntimeStatusClosed, udf.RuntimeStatusReasonRuntimeClosed
	}
	message := strings.ToLower(err.Error())
	switch {
	case strings.Contains(message, "contract does not match"),
		strings.Contains(message, "capability set does not match"),
		strings.Contains(message, "protocol version"):
		return udf.RuntimeStatusContractMismatch, udf.RuntimeStatusReasonCapabilityMismatch
	case strings.Contains(message, "deadline exceeded"), strings.Contains(message, "timeout"):
		return udf.RuntimeStatusTimeout, udf.RuntimeStatusReasonRequestTimeout
	case strings.Contains(message, "connection"), strings.Contains(message, "transport"),
		strings.Contains(message, "flight"), strings.Contains(message, "unavailable"):
		return udf.RuntimeStatusUnavailable, udf.RuntimeStatusReasonWorkerUnavailable
	default:
		return udf.RuntimeStatusInternal, udf.RuntimeStatusReasonRuntimeError
	}
}

// ValidateDefinition asks the worker to compile the exact artifact that a
// CREATE or REPLACE is about to publish. The worker compiles it only: it
// does not run top-level code, import dependencies or call the handler.
func (r *Runtime) ValidateDefinition(ctx context.Context, definition *udf.RoutineDefinition) error {
	if err := r.gate(); err != nil {
		return err
	}
	if definition == nil {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: nil Python routine definition")
	}
	if definition.Language != udf.LanguagePython {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported UDF language %q", definition.Language)
	}
	if strings.TrimSpace(definition.Handler) == "" {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python handler is required")
	}
	object := Definition{
		Handler: definition.Handler, Mode: definition.Mode,
		ABIContract: definition.ABIContract, AdapterVersion: definition.AdapterVersion,
		SDKVersion: definition.SDKVersion, DefinitionSchemaVersion: definition.DefinitionSchemaVersion,
		ArtifactDigest: definition.ArtifactDigest, EnvironmentDigest: definition.EnvironmentDigest,
	}
	routine, err := object.routine(definition.NullPolicy, definition.DefinitionFingerprint,
		definition.Args, returnTypes(definition.ReturnType, definition.ReturnTypes))
	if err != nil {
		return err
	}
	return r.client.ValidateDefinition(ctx, definition.AccountID, routine, definition.Source)
}

// invocationRoutine checks a Python invocation and returns it as a remote
// routine call.
func invocationRoutine(invocation *udf.Invocation) (*remote.Routine, error) {
	if invocation.Language != udf.LanguagePython {
		return nil, udferr.Newf("python udf: unsupported language %q", invocation.Language)
	}
	if invocation.Handler == "" {
		return nil, udferr.Newf("python udf: handler is required")
	}
	if !invocation.MayError || invocation.SecurityMode != "INVOKER" || invocation.Leakproof {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python invocation semantic contract is not supported")
	}
	returns := returnTypes(invocation.ReturnType, invocation.ReturnTypes)
	want, err := wantedValue(invocation)
	if err != nil {
		return nil, err
	}
	object := Definition{
		Handler: invocation.Handler, Mode: invocation.Mode,
		ABIContract: invocation.ABIContract, AdapterVersion: invocation.AdapterVersion,
		SDKVersion: invocation.SDKVersion, DefinitionSchemaVersion: invocation.DefinitionSchemaVersion,
		ArtifactDigest: invocation.ArtifactDigest, EnvironmentDigest: invocation.EnvironmentDigest,
	}
	routine, err := object.routine(invocation.NullPolicy, invocation.DefinitionFingerprint, invocation.Args, returns)
	if err != nil {
		return nil, err
	}
	routine.FunctionRef = invocation.FunctionRef
	routine.Want = []int{want}
	routine.MayError = invocation.MayError
	routine.SecurityMode = invocation.SecurityMode
	routine.Leakproof = invocation.Leakproof
	routine.CallsiteID = invocation.CallsiteID
	routine.ArtifactBlob = invocation.Source
	return routine, nil
}

// returnTypes is every value a routine returns.
func returnTypes(returnType types.Type, several []types.Type) []types.Type {
	if several != nil {
		return several
	}
	return []types.Type{returnType}
}

// wantedValue is the value (0-based) an invocation yields.
func wantedValue(invocation *udf.Invocation) (int, error) {
	if invocation.ReturnTypes == nil {
		if invocation.ValueIndex != 0 {
			return 0, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python routine returns one value but the call selects value %d", invocation.ValueIndex)
		}
		return 0, nil
	}
	if invocation.ValueIndex < 1 || invocation.ValueIndex > len(invocation.ReturnTypes) {
		return 0, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python routine returns %d values but the call selects value %d", len(invocation.ReturnTypes), invocation.ValueIndex)
	}
	if !invocation.ReturnType.Eq(invocation.ReturnTypes[invocation.ValueIndex-1]) {
		return 0, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python call result type does not match value %d", invocation.ValueIndex)
	}
	return invocation.ValueIndex - 1, nil
}

// language is Python as the remote client sees it.
type language struct{}

func (language) Name() string { return udf.LanguagePython }

// languageCapabilities is the "python" entry of a worker's capabilities.
type languageCapabilities struct {
	DefinitionSchemaVersions []int    `json:"definition_schema_versions"`
	ABIContract              string   `json:"abi_contract"`
	AdapterVersion           string   `json:"adapter_version"`
	SDKVersion               string   `json:"sdk_version"`
	Modes                    []string `json:"modes"`
	NullPolicies             []string `json:"null_policies"`
}

func decodeLanguageCapabilities(raw json.RawMessage) (languageCapabilities, error) {
	var value languageCapabilities
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return languageCapabilities{}, errutil.Wrapf(err, "python udf: decode worker capabilities")
	}
	return value, nil
}

func (language) CheckCapabilities(raw json.RawMessage) error {
	value, err := decodeLanguageCapabilities(raw)
	if err != nil {
		return err
	}
	if !slices.Contains(value.DefinitionSchemaVersions, udf.PythonDefinitionSchemaVersion) ||
		value.ABIContract != udf.PythonABIContract ||
		value.AdapterVersion != udf.PythonAdapterVersion ||
		value.SDKVersion != udf.PythonSDKVersion {
		return udferr.Newf("python udf: worker capability contract does not match the current contract")
	}
	if !slices.Equal(value.Modes, []string{ModeScalar, ModeVector}) ||
		!slices.Equal(value.NullPolicies, []string{NullCallHandler, NullReturnNull}) {
		return udferr.Newf("python udf: worker capability set does not match the current contract")
	}
	return nil
}

// CheckArtifact checks a resolved Python source against its digest. A
// resolver is an execution boundary, so the source contract holds even for
// a resolver other than FileArtifactStore.
func (language) CheckArtifact(a remote.Artifact, blob string) error {
	if blob == "" || !utf8.ValidString(blob) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python artifact source is empty or not valid UTF-8")
	}
	if int64(len(blob)) > DefaultMaxArtifactBytes {
		return udferr.Newf("RESOURCE_EXHAUSTED: Python artifact exceeds %d bytes", DefaultMaxArtifactBytes)
	}
	if udf.PythonInlineArtifactDigest(a.Name, blob) != a.Digest {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python artifact digest does not match the immutable source")
	}
	return nil
}
