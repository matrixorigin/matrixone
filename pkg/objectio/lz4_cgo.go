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

//go:build cgo && !mo_purego_lz4

package objectio

import (
	"github.com/pierrec/lz4/v4"

	"github.com/matrixorigin/matrixone/cgo"
)

func decodeLZ4Block(src, dst []byte) (int, error) {
	// Avoid CGO for small blocks and literal-heavy blocks that didn't shrink.
	if len(dst) >= 64<<10 && len(src) < len(dst) && cgo.TryDecompressLZ4(src, dst) {
		return len(dst), nil
	}
	// On rejection or short output, preserve the original decoder's rules
	// for historical blocks, including short final literal sequences.
	return lz4.UncompressBlock(src, dst)
}
