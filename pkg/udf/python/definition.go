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
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote"
)

const (
	ModeScalar      = "SCALAR"
	ModeVector      = "VECTOR"
	NullCallHandler = "CALLED_ON_NULL_INPUT"
	NullReturnNull  = "RETURNS_NULL_ON_NULL_INPUT"
)

// TypeDescriptor is the Arrow type descriptor of an argument or value; the
// definition fingerprint covers it.
type TypeDescriptor = remote.TypeDescriptor

// NewTypeDescriptor returns the descriptor of typ. An unsupported type is
// reported as a Python one: this is what CREATE FUNCTION ... LANGUAGE
// PYTHON tells the user.
func NewTypeDescriptor(typ types.Type) (TypeDescriptor, error) {
	descriptor, err := remote.NewTypeDescriptor(typ)
	if err != nil {
		if message, ok := strings.CutPrefix(err.Error(), "remote udf "); ok {
			return descriptor, udferr.New("python udf " + message)
		}
	}
	return descriptor, err
}

// Definition is the Python definition object: the part of OpenInvocation
// and ValidateDefinition that only the Python worker reads.
type Definition struct {
	Handler                 string `json:"handler"`
	Mode                    string `json:"mode"`
	ABIContract             string `json:"abi_contract"`
	AdapterVersion          string `json:"adapter_version"`
	SDKVersion              string `json:"sdk_version"`
	DefinitionSchemaVersion int    `json:"definition_schema_version"`
	ArtifactDigest          string `json:"artifact_digest"`
	EnvironmentDigest       string `json:"environment_digest"`
}

// routine checks d and the definition fingerprint, and returns the remote
// routine of a Python function with these types and NULL policy.
func (d *Definition) routine(nullPolicy, fingerprint string, args, returns []types.Type) (*remote.Routine, error) {
	if d.Handler == "" {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python handler is required")
	}
	if strings.Contains(d.Handler, ":") {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python external handler import requires an immutable artifact catalog")
	}
	if d.Mode != ModeScalar && d.Mode != ModeVector {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported Python mode %q", d.Mode)
	}
	if nullPolicy != NullCallHandler && nullPolicy != NullReturnNull {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported Python NULL policy %q", nullPolicy)
	}
	if d.ABIContract != udf.PythonABIContract || d.AdapterVersion != udf.PythonAdapterVersion {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported Python ABI contract %q/%q", d.ABIContract, d.AdapterVersion)
	}
	if d.SDKVersion != udf.PythonSDKVersion {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported Python SDK %q", d.SDKVersion)
	}
	if d.DefinitionSchemaVersion != udf.PythonDefinitionSchemaVersion {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: unsupported Python definition schema %d", d.DefinitionSchemaVersion)
	}
	if !udf.IsSHA256Digest(d.ArtifactDigest) {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python artifact digest is invalid")
	}
	environmentDigest, err := udf.PythonEnvironmentDigest()
	if err != nil {
		return nil, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Python environment digest is unavailable")
	}
	if d.EnvironmentDigest != environmentDigest {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python environment digest does not match the current worker contract")
	}
	if !udf.IsSHA256Digest(fingerprint) {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python definition fingerprint is invalid")
	}
	argDescriptors := make([]TypeDescriptor, len(args))
	for i, typ := range args {
		if argDescriptors[i], err = NewTypeDescriptor(typ); err != nil {
			return nil, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Python argument descriptor %d", i)
		}
	}
	if len(returns) == 0 {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python routine has no return type")
	}
	returnDescriptors := make([]TypeDescriptor, len(returns))
	for i, typ := range returns {
		if returnDescriptors[i], err = NewTypeDescriptor(typ); err != nil {
			return nil, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Python return descriptor %d", i)
		}
	}
	expected, err := DefinitionFingerprint(
		d.DefinitionSchemaVersion, d.Handler, d.Mode, nullPolicy,
		d.ABIContract, d.AdapterVersion, d.ArtifactDigest, d.EnvironmentDigest, d.SDKVersion,
		argDescriptors, returnDescriptors,
	)
	if err != nil {
		return nil, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: Python definition fingerprint cannot be computed")
	}
	if fingerprint != expected {
		return nil, udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: Python definition fingerprint does not match the typed definition")
	}
	object, err := json.Marshal(d)
	if err != nil {
		return nil, errutil.Wrapf(err, "python udf: encode definition")
	}
	return &remote.Routine{
		Language:              udf.LanguagePython,
		Args:                  args,
		Returns:               returns,
		NullPolicy:            nullPolicy,
		DefinitionFingerprint: fingerprint,
		Definition:            object,
		Artifact:              remote.Artifact{Name: d.Handler, Digest: d.ArtifactDigest},
	}, nil
}

// definitionFingerprintBody is the canonical executable contract.  Source is
// deliberately absent: original source is a catalog/audit payload, while the
// immutable artifact digest identifies the exact bytes that may be executed.
// Changing a type or execution policy must invalidate the definition even
// when the artifact bytes stay unchanged.
type definitionFingerprintBody struct {
	DefinitionSchemaVersion int              `json:"definition_schema_version"`
	Handler                 string           `json:"handler"`
	Mode                    string           `json:"mode"`
	NullPolicy              string           `json:"null_policy"`
	ABIContract             string           `json:"abi_contract"`
	AdapterVersion          string           `json:"adapter_version"`
	ArtifactDigest          string           `json:"artifact_digest"`
	EnvironmentDigest       string           `json:"environment_digest"`
	SDKVersion              string           `json:"sdk_version"`
	ArgTypes                []TypeDescriptor `json:"arg_types,omitempty"`
	ReturnType              *TypeDescriptor  `json:"return_type,omitempty"`
	// ReturnTypes replaces ReturnType for a function that returns several
	// values.
	ReturnTypes []TypeDescriptor `json:"return_types,omitempty"`
}

// DefinitionFingerprint computes the canonical current Python definition
// fingerprint.  Callers must pass descriptors produced by NewTypeDescriptor;
// validating here makes the worker and the remote client reject an identity whose type
// metadata is not part of the supported Arrow contract before user code runs.
func DefinitionFingerprint(
	definitionSchemaVersion int,
	handler, mode, nullPolicy, abiContract, adapterVersion string,
	artifactDigest, environmentDigest, sdkVersion string,
	args []TypeDescriptor,
	returns []TypeDescriptor,
) (string, error) {
	if definitionSchemaVersion <= 0 || handler == "" ||
		mode == "" || nullPolicy == "" || abiContract == "" ||
		adapterVersion == "" || sdkVersion == "" || artifactDigest == "" ||
		environmentDigest == "" {
		return "", udferr.Newf("python definition fingerprint has incomplete metadata")
	}
	for index, descriptor := range args {
		if err := descriptor.Validate(); err != nil {
			return "", errutil.Wrapf(err, "argument descriptor %d", index)
		}
	}
	if len(returns) == 0 {
		return "", udferr.Newf("python definition fingerprint has no return descriptor")
	}
	for index, descriptor := range returns {
		if err := descriptor.Validate(); err != nil {
			return "", errutil.Wrapf(err, "return descriptor %d", index)
		}
	}
	body := definitionFingerprintBody{
		DefinitionSchemaVersion: definitionSchemaVersion,
		Handler:                 handler,
		Mode:                    mode,
		NullPolicy:              nullPolicy,
		ABIContract:             abiContract,
		AdapterVersion:          adapterVersion,
		ArtifactDigest:          artifactDigest,
		EnvironmentDigest:       environmentDigest,
		SDKVersion:              sdkVersion,
		ArgTypes:                args,
	}
	if len(returns) == 1 {
		body.ReturnType = &returns[0]
	} else {
		body.ReturnTypes = returns
	}
	canonical, err := json.Marshal(body)
	if err != nil {
		return "", errutil.Wrapf(err, "marshal definition fingerprint")
	}
	digest := sha256.Sum256(canonical)
	return hex.EncodeToString(digest[:]), nil
}
