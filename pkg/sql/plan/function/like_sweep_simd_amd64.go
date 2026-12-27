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

//go:build amd64 && go1.27 && goexperiment.simd

package function

import "simd/archsimd"

// AVX2 has the broadcast of a byte.
var likeSweepSIMD = archsimd.X86.AVX2()

func allPositive(x archsimd.Int8x16) bool {
	return x.Greater(archsimd.Int8x16{}).ToBits() == 1<<16-1
}
