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

package function

import (
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func checkIvfExactPKIn(_ []overload, inputs []types.Type) checkResult {
	if len(inputs) == 2 && inputs[1].IsVarlen() && isIvfExactKeyType(inputs[0].Oid) {
		return newCheckResultWithSuccess(0)
	}
	if len(inputs) == 3 && docfilter.SupportsBitset(inputs[0]) && inputs[1].IsVarlen() && inputs[2].Oid == types.T_int64 {
		return newCheckResultWithSuccess(1)
	}
	return newCheckResultWithFailure(failedFunctionParametersWrong)
}

func isIvfExactKeyType(oid types.T) bool {
	return keycodec.SupportsExactRawRuntimeFilter(oid) || oid == types.T_float32 ||
		oid == types.T_float64 || oid == types.T_Rowid
}

func newIvfExactPKIn() (executeLogicOfOverload, executeResetOfOverload, executeFreeOfOverload, executeRetainedBytesOfOverload) {
	op := new(ivfExactPKIn)
	return op.eval, op.reset, op.reset, nil
}

type ivfExactPKIn struct {
	contains func(*vector.Vector, int) bool
}

func (op *ivfExactPKIn) reset() error {
	op.contains = nil
	return nil
}

func (op *ivfExactPKIn) eval(
	args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList,
) error {
	probe, encoded := args[0], args[1]
	if op.contains == nil {
		if !encoded.IsConst() || encoded.IsConstNull() {
			return moerr.NewInvalidInput(proc.Ctx, "IVF membership requires a constant, non-null key vector")
		}
		matcher, err := ivfKeyMatcher(encoded.GetBytesAt(0), *probe.GetType())
		if err != nil {
			return err
		}
		op.contains = matcher
	}

	out := vector.MustFunctionResult[bool](result)
	for row := 0; row < length; row++ {
		match := !probe.IsNull(uint64(row)) && op.contains(probe, row)
		if err := out.Append(match, false); err != nil {
			return err
		}
	}
	return nil
}

func ivfKeyMatcher(encoded []byte, probeType types.Type) (func(*vector.Vector, int) bool, error) {
	var keys vector.Vector
	defer keys.Free(nil)
	if len(encoded) > keycodec.MembershipKeyChunkBytes {
		return nil, moerr.NewInvalidInputNoCtx("IVF membership key vector exceeds chunk size")
	}
	if err := keys.UnmarshalBinary(encoded); err != nil {
		return nil, err
	}
	keyType := *keys.GetType()
	if keys.IsConst() || keys.Length() == 0 || keys.Length() > keycodec.KeyChunkRows ||
		keyType.Oid != probeType.Oid || keyType.Scale != probeType.Scale || !isIvfExactKeyType(keyType.Oid) {
		return nil, moerr.NewInvalidInputNoCtx("IVF membership key vector has incompatible type or shape")
	}

	switch keyType.Oid {
	case types.T_float32:
		// These are identities of already-qualified rows, not a SQL "="
		// predicate. Floating map keys cannot find even the same NaN again.
		codec := keycodec.NewFloat32Codec(keyType.Scale)
		return newIVFKeySet(&keys, func(v *vector.Vector, row int) uint32 {
			return codec.CanonicalBits(vector.GetFixedAtNoTypeCheck[float32](v, row))
		}), nil
	case types.T_float64:
		return newIVFKeySet(&keys, func(v *vector.Vector, row int) uint64 {
			return keycodec.CanonicalFloat64Bits(vector.GetFixedAtNoTypeCheck[float64](v, row))
		}), nil
	}

	set := make(map[string]struct{}, keys.Length())
	for row := 0; row < keys.Length(); row++ {
		if !keys.IsNull(uint64(row)) {
			set[string(keys.GetRawBytesAt(row))] = struct{}{}
		}
	}
	return func(v *vector.Vector, row int) bool {
		_, ok := set[string(v.GetRawBytesAt(row))]
		return ok
	}, nil
}

func newIVFKeySet[K comparable](keys *vector.Vector, get func(*vector.Vector, int) K) func(*vector.Vector, int) bool {
	set := make(map[K]struct{}, keys.Length())
	for row := 0; row < keys.Length(); row++ {
		if !keys.IsNull(uint64(row)) {
			set[get(keys, row)] = struct{}{}
		}
	}
	return func(v *vector.Vector, row int) bool {
		_, ok := set[get(v, row)]
		return ok
	}
}

func newIvfIntegerSetIn() (executeLogicOfOverload, executeResetOfOverload, executeFreeOfOverload, executeRetainedBytesOfOverload) {
	var filter docfilter.MembershipFilter
	eval := func(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) error {
		probe, data, keyType := args[0], args[1], args[2]
		if filter == nil {
			if !data.IsConst() || data.IsConstNull() || !keyType.IsConst() || keyType.IsConstNull() ||
				vector.GetFixedAtNoTypeCheck[int64](keyType, 0) != int64(probe.GetType().Oid) {
				return moerr.NewInvalidInput(proc.Ctx, "IVF integer set has an incompatible parameter or primary-key type")
			}
			var err error
			filter, err = docfilter.NewOwnedIntegerSet(data.GetBytesAt(0), docfilter.AdmissionForService(proc.GetService()))
			if err != nil {
				return err
			}
		}
		hits := filter.TestVector(probe, nil)
		if len(hits) != length {
			return moerr.NewInternalError(proc.Ctx, "IVF integer set returned an invalid row count")
		}
		out := vector.MustFunctionResult[bool](result)
		for _, hit := range hits {
			if err := out.Append(hit != 0, false); err != nil {
				return err
			}
		}
		return nil
	}
	release := func() error {
		if filter != nil {
			filter.Free()
			filter = nil
		}
		return nil
	}
	return eval, release, release, nil
}
