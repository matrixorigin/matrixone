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
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/udf"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// Routine is a routine call as the remote runtime sends it: the fields the
// runtime builds and checks itself, and the definition object that only the
// server reads. The language's own package (pkg/udf/python) builds and checks
// the definition object; the runtime knows no language.
type Routine struct {
	FunctionRef udf.FunctionRef
	Language    string
	// Args are the argument types; Returns every value the routine returns.
	Args    []types.Type
	Returns []types.Type
	// Want lists the values (0-based) the call site uses: the server ships
	// those, one output each, in this order.
	Want         []int
	NullPolicy   string
	MayError     bool
	SecurityMode string
	Leakproof    bool
	CallsiteID   string
	// DefinitionFingerprint covers the generic fields and the definition: a
	// changed definition is a new function to the server.
	DefinitionFingerprint string
	// Definition is the server-specific definition object, sent unread.
	Definition json.RawMessage
	// Artifact is the code blob the server needs: resolved by the CN from
	// its digest and sent with the call. Empty Digest: none.
	Artifact Artifact
	// ArtifactBlob is the artifact itself, for a client without a resolver
	// (tests and local development); a client with one refuses it.
	ArtifactBlob string
}

// Artifact names a content-addressed code blob of an account.
type Artifact struct {
	Name   string
	Digest string
}

// Statement is what every call of one statement shares.
type Statement struct {
	// ID is the statement's id; empty for a call outside a statement, which
	// then gets an execution group of its own.
	ID               string
	Context          map[string]string
	StatementContext *udf.StatementContext
	SecurityFrame    *udf.SecurityFrame
}

// descriptors returns the Arrow type descriptors of r's arguments and values.
func (r *Routine) descriptors() (args, returns []TypeDescriptor, err error) {
	args = make([]TypeDescriptor, len(r.Args))
	for i, typ := range r.Args {
		if args[i], err = NewTypeDescriptor(typ); err != nil {
			return nil, nil, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: argument descriptor %d", i)
		}
	}
	returns = make([]TypeDescriptor, len(r.Returns))
	for i, typ := range r.Returns {
		if returns[i], err = NewTypeDescriptor(typ); err != nil {
			return nil, nil, errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION: return descriptor %d", i)
		}
	}
	return args, returns, nil
}

// validateDefinition checks the fields of r that a definition has.
func (r *Routine) validateDefinition() error {
	if r == nil {
		return udferr.Newf("remote udf: nil routine")
	}
	if r.Language == "" {
		return udferr.Newf("remote udf: routine has no language")
	}
	if len(r.Returns) == 0 {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine has no return type")
	}
	if !udf.IsSHA256Digest(r.DefinitionFingerprint) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine definition fingerprint is invalid")
	}
	if len(r.Definition) == 0 || !json.Valid(r.Definition) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine has no definition object")
	}
	if r.Artifact.Digest != "" && (r.Artifact.Name == "" || !udf.IsSHA256Digest(r.Artifact.Digest)) {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine artifact reference is invalid")
	}
	return nil
}

// validateCall checks every field of r that a call needs.
func (r *Routine) validateCall() error {
	if err := r.validateDefinition(); err != nil {
		return err
	}
	if err := r.FunctionRef.Validate(); err != nil {
		return errutil.Wrapf(err, "UNSUPPORTED_ROUTINE_VERSION")
	}
	if len(r.Want) == 0 {
		return udferr.Newf("remote udf: routine call wants no value")
	}
	for i, k := range r.Want {
		if k < 0 || k >= len(r.Returns) || slices.Contains(r.Want[:i], k) {
			return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine call wants value %d of %d", k+1, len(r.Returns))
		}
	}
	if r.CallsiteID == "" || len(r.CallsiteID) > 256 || strings.ContainsAny(r.CallsiteID, "\r\n") {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine call has no valid callsite id")
	}
	return nil
}

// validate checks a statement's context.
func (s *Statement) validate(r *Routine) error {
	if s == nil || s.StatementContext == nil {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine call has no statement context")
	}
	if err := s.StatementContext.Validate(); err != nil {
		return err
	}
	if s.SecurityFrame == nil {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine call has no security frame")
	}
	if err := s.SecurityFrame.Validate(); err != nil {
		return err
	}
	if s.SecurityFrame.Mode != r.SecurityMode {
		return udferr.Newf("UNSUPPORTED_ROUTINE_VERSION: routine security mode does not match its frame")
	}
	return nil
}
