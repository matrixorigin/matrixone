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

package types

import (
	"context"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// A vector may also be written in sparse text form, listing only its non-zero
// elements by 0-based index, then the dimension:
//
//	{0:1.5,2:3.5}/5   is   [1.5,0,3.5,0,0]
//
// The value is still a dense vector: the form only spares writing the zeros.
// Pairs may come in any order; an index may appear once and must be below the
// dimension; "{}/N" is the zero vector. Each element is parsed as in the
// "[...]" form. See docs/design/20261215-sparse-vector-types.md.

// sparseTextToArray parses input, the text with its spaces removed; str is
// the text as given, for error messages.
func sparseTextToArray[T ArrayElement](ctx context.Context, str, input string) ([]T, error) {
	malformed := func() error {
		return moerr.NewInvalidInputf(parseErrorContext(ctx), "malformed sparse vector input: %s", str)
	}
	end := strings.LastIndex(input, "}/")
	if end < 0 {
		return nil, malformed()
	}
	dim, ok := parseSparseIndex(input[end+2:])
	if !ok || dim < 1 {
		return nil, malformed()
	}
	if dim > MaxArrayDimension {
		return nil, moerr.NewInvalidInputf(parseErrorContext(ctx), "typeLen is over the MaxVectorLen: %v", MaxArrayDimension)
	}
	result := make([]T, dim)
	body := input[1:end]
	if body == "" {
		return result, nil
	}
	seen := make([]uint64, (dim+63)/64)
	for _, pair := range strings.Split(body, ",") {
		idxStr, valStr, ok := strings.Cut(pair, ":")
		if !ok {
			return nil, malformed()
		}
		idx, ok := parseSparseIndex(idxStr)
		if !ok {
			return nil, malformed()
		}
		if idx >= dim {
			return nil, moerr.NewInvalidInputf(parseErrorContext(ctx),
				"sparse vector index %d is out of range for dimension %d", idx, dim)
		}
		if seen[idx/64]&(1<<(idx%64)) != 0 {
			return nil, moerr.NewInvalidInputf(parseErrorContext(ctx), "sparse vector index %d appears twice", idx)
		}
		seen[idx/64] |= 1 << (idx % 64)
		v, err := stringToTWithContext[T](ctx, valStr)
		if err != nil {
			return nil, err
		}
		result[idx] = v
	}
	return result, nil
}

// parseSparseIndex parses an index or a dimension: decimal digits only, no
// sign.
func parseSparseIndex(s string) (int, bool) {
	if s == "" || len(s) > 10 {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.Atoi(s)
	return n, err == nil
}
