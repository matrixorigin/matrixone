// Copyright 2026 Matrix Origin
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"bytes"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"vitess.io/vitess/go/mysql/collations/colldata"
)

// MySQL collation 224 is utf8mb4_unicode_ci (UCA 4.0, PAD SPACE).
// LIKE matches the original value including terminal spaces.
var unicodeCI = colldata.Lookup(224)

func unicodeCIKey(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	input := vector.GenerateFunctionStrParameter(args[0])
	out := vector.MustFunctionResult[types.Varlena](result)
	var key []byte
	for row := uint64(0); row < uint64(rows); row++ {
		v, null := input.GetStrValue(row)
		null = null || selected.Contains(row)
		key = key[:0]
		if !null {
			key = unicodeCI.WeightString(key, bytes.TrimRight(v, " "), 0)
		}
		if err := out.AppendBytes(key, null); err != nil {
			return err
		}
	}
	return nil
}

func unicodeCILike(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int, selected *FunctionSelectList) error {
	left := vector.GenerateFunctionStrParameter(args[0])
	right := vector.GenerateFunctionStrParameter(args[1])
	out := vector.MustFunctionResult[bool](result)
	for row := uint64(0); row < uint64(rows); row++ {
		v, ln := left.GetStrValue(row)
		pattern, rn := right.GetStrValue(row)
		null := ln || rn || selected.Contains(row)
		match := !null && unicodeCI.Wildcard(pattern, 0, 0, 0).Match(v)
		if err := out.Append(match, null); err != nil {
			return err
		}
	}
	return nil
}
