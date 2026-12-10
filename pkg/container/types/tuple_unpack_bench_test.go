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

package types

import (
	"math"
	"strconv"
	"testing"
)

var unpackInt64Values = [...]int64{0, 42, math.MaxInt64, -42, math.MinInt64}

func TestUnpackNthElementInt64Boundaries(t *testing.T) {
	for _, value := range unpackInt64Values {
		t.Run(strconv.FormatInt(value, 10), func(t *testing.T) {
			packer := NewPacker()
			packer.EncodeInt64(value)
			packer.EncodeInt64(123456789)
			element, typ, err := UnpackNthElement(packer.GetBuf(), 0)
			if err != nil {
				t.Fatalf("decode failed: %v", err)
			}
			if typ != T_int64 || element != value {
				t.Fatalf("unexpected decode: value=%v type=%v", element, typ)
			}
		})
	}
}

var unpackNthInt64Sink any

func BenchmarkUnpackNthElementInt64(b *testing.B) {
	for _, value := range unpackInt64Values {
		b.Run(strconv.FormatInt(value, 10), func(b *testing.B) {
			packer := NewPacker()
			packer.EncodeInt64(value)
			packer.EncodeInt64(123456789)
			encoded := packer.GetBuf()
			element, typ, err := UnpackNthElement(encoded, 0)
			if err != nil || typ != T_int64 || element != value {
				b.Fatalf("unexpected decode: value=%v type=%v err=%v", element, typ, err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				element, _, _ = UnpackNthElement(encoded, 0)
				unpackNthInt64Sink = element
			}
		})
	}
}
