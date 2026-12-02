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

package batch

import (
	"bytes"
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// MoBatchToString returns the first printN rows of each column of moBat as
// text.
func MoBatchToString(moBat *Batch, printN int) string {
	if moBat == nil {
		return "empty batch"
	}
	n := 0
	buf := new(bytes.Buffer)
	for i, vec := range moBat.Vecs {
		if vec == nil {
			fmt.Fprintf(buf, "[col%v] = nil\n", i)
			continue
		}
		if n = vec.Length(); n < printN {
			printN = n
		}
		fmt.Fprintf(buf, "[col%v] = %v\n", i, vector.MoVectorToString(vec, printN))
	}
	return buf.String()
}
