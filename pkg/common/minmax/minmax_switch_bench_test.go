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
	"fmt"
	"math"
	"math/bits"
	"math/rand"
	"testing"
)

// switchValid makes words of 4 valid rows, which the kernels visit row by row,
// and of 32, which they mask, in one kind only, in alternation, or in a random
// order with the same mix.
func switchValid(words int, pattern string) []uint64 {
	r := rand.New(rand.NewSource(3))
	v := make([]uint64, words)
	pick := func(k int) uint64 {
		var w uint64
		for bits.OnesCount64(w) < k {
			w |= 1 << uint(r.Intn(64))
		}
		return w
	}
	for i := range v {
		masked := false
		switch pattern {
		case "visit":
		case "masked":
			masked = true
		case "alternate":
			masked = i%2 == 1
		case "random":
			masked = r.Intn(2) == 1
		}
		if masked {
			v[i] = pick(32)
		} else {
			v[i] = pick(4)
		}
	}
	return v
}

// BenchmarkSwitch measures the valid kernels when consecutive words take
// different paths. On AVX2 the float kernels once paid hundreds of cycles per
// switch, as their visit path ran legacy SSE code; alternate and random should
// cost about the mean of visit and masked.
func BenchmarkSwitch(b *testing.B) {
	const words = 128
	r := rand.New(rand.NewSource(1))
	f32 := make([]float32, 64*words)
	f64 := make([]float64, 64*words)
	i32 := make([]int32, 64*words)
	for i := range f32 {
		f32[i] = float32(r.NormFloat64())
		f64[i] = r.NormFloat64()
		i32[i] = int32(r.Uint32())
	}
	for _, p := range []string{"visit", "masked", "alternate", "random"} {
		valid := switchValid(words, p)
		b.Run(fmt.Sprintf("float32/%s", p), func(b *testing.B) {
			inf := float32(math.Inf(1))
			for b.Loop() {
				float32ValidSIMD(f32, valid, inf, -inf)
			}
		})
		b.Run(fmt.Sprintf("float64/%s", p), func(b *testing.B) {
			for b.Loop() {
				float64ValidSIMD(f64, valid, math.Inf(1), math.Inf(-1))
			}
		})
		b.Run(fmt.Sprintf("int32/%s", p), func(b *testing.B) {
			for b.Loop() {
				int32ValidSIMD(i32, valid, i32[0], i32[0])
			}
		})
	}
}
