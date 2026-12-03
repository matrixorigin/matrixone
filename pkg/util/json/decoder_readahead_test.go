// Copyright 2022 Matrix Origin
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

// Classic encoding/json (GOEXPERIMENT=nojsonv2) reads one byte past a value
// before returning it, so this holds for the default and json_segmentio
// backends only.

//go:build goexperiment.jsonv2 || json_segmentio

package json

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A Decoder must return a complete object, array or string without waiting
// for more input. A top-level number or literal needs the next byte, as in
// encoding/json.
type blockAfter struct {
	data []byte
}

func (b *blockAfter) Read(p []byte) (int, error) {
	if len(b.data) == 0 {
		panic("read past the first value")
	}
	n := copy(p, b.data)
	b.data = b.data[n:]
	return n, nil
}

func TestDecoderDoesNotReadAhead(t *testing.T) {
	for _, s := range []string{`{"x":1}`, `[1]`, `"s"`} {
		d := NewDecoder(&blockAfter{data: []byte(s)})
		var x any
		require.NoError(t, d.Decode(&x), s)
	}
}
