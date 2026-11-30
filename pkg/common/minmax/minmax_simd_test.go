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

import "testing"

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
}
