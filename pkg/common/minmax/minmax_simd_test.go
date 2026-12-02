//go:build (amd64 || arm64) && go1.27 && goexperiment.simd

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

package minmax

import (
	"math"
	"math/rand"
	"testing"
)

// A SIMD build runs the kernels, rather than falling back to the scalar loops
// that would give the same answers.
func TestSIMDKernelsRun(t *testing.T) {
	if _, _, ok := integerSIMD(make([]int8, 32)); !ok {
		t.Error("no int8 kernel")
	}
	if _, _, ok := integerSIMD(make([]uint64, 32)); !ok {
		t.Error("no uint64 kernel")
	}
	if _, _, ok := floatSIMD(make([]float32, 32), 1, -1); !ok {
		t.Error("no float32 kernel")
	}
	if _, _, ok := floatSIMD(make([]float64, 32), 1, -1); !ok {
		t.Error("no float64 kernel")
	}
	// Below minRows the scalar loop is faster.
	if _, _, ok := integerSIMD(make([]int8, 31)); ok {
		t.Error("kernel ran on a column shorter than minRows")
	}
	// So it is for a mostly NULL column where scalarBelow says so.
	sparse := make([]uint64, 4)
	sparse[0] = 1
	if _, _, ok := floatValidSIMD(make([]float32, 256), sparse, 1, -1); ok != (scalarBelow32 == 0) {
		t.Errorf("float32 kernel ran = %v on 1 valid row in 256, scalarBelow32 = %v", ok, scalarBelow32)
	}
	if _, _, ok := floatValidSIMD(make([]float64, 256), sparse, 1, -1); ok != (scalarBelow64 == 0) {
		t.Errorf("float64 kernel ran = %v on 1 valid row in 256, scalarBelow64 = %v", ok, scalarBelow64)
	}
}

// TestValidKernelsDifferential runs the float valid kernels directly, past
// the density check that sends mostly NULL columns to the scalar loop, so
// they stay tested at every density.
func TestValidKernelsDifferential(t *testing.T) {
	r := rand.New(rand.NewSource(33502))
	for range 300 {
		n := 64 * (1 + r.Intn(10))
		valid := randomMask(r, n)
		c32 := randomFloats(r, n, []float32{float32(math.NaN()), math.Float32frombits(0xffc00001),
			float32(math.Copysign(0, -1)), float32(math.Inf(1)), float32(math.Inf(-1))})
		c64 := randomFloats(r, n, []float64{math.NaN(), math.Float64frombits(0xfff8000000000001),
			math.Copysign(0, -1), math.Inf(1), math.Inf(-1)})
		inf32, inf64 := float32(math.Inf(1)), math.Inf(1)
		wl32, wh32 := refFloat(c32, valid, inf32, -inf32)
		if gl, gh := float32ValidSIMD(c32, valid, inf32, -inf32); !sameFloat(gl, wl32) || !sameFloat(gh, wh32) {
			t.Fatalf("float32 kernel n=%d: got %v, %v, want %v, %v, valid %x", n, gl, gh, wl32, wh32, valid)
		}
		wl64, wh64 := refFloat(c64, valid, inf64, -inf64)
		if gl, gh := float64ValidSIMD(c64, valid, inf64, -inf64); !sameFloat(gl, wl64) || !sameFloat(gh, wh64) {
			t.Fatalf("float64 kernel n=%d: got %v, %v, want %v, %v, valid %x", n, gl, gh, wl64, wh64, valid)
		}
	}
}
