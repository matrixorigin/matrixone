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

package sqlcompat

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/unicode"
)

// FoldKey returns the lowest rune in each Unicode 15.0 simple-fold cycle.
func FoldKey(value string) string {
	var folded strings.Builder
	for _, r := range value {
		minimum := r
		for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
			minimum = min(minimum, next)
		}
		folded.WriteRune(minimum)
	}
	return folded.String()
}
