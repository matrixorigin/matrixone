// Copyright 2021 Matrix Origin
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

package vector

import (
	"bytes"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// MoVectorToString returns the first printN rows of v as text.
func MoVectorToString(v *Vector, printN int, opts ...types.TypePrintOpt) string {
	if v == nil || v.Length() == 0 {
		return "empty vector"
	}
	if printN > v.Length() {
		printN = v.Length()
	}
	var w bytes.Buffer
	_, _ = w.WriteString(fmt.Sprintf("[%d]: ", v.Length()))
	for i := 0; i < printN; i++ {
		if i > 0 {
			_ = w.WriteByte(',')
		}
		if v.IsNull(uint64(i)) {
			_, _ = w.WriteString(types.TypeStringValue(*v.GetType(), nil, true))
		} else {
			_, _ = w.WriteString(types.TypeStringValue(*v.GetType(), GetAny(v, i, false), false, opts...))
		}
	}
	return w.String()
}
