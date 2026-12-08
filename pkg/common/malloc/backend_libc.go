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

//go:build !mo_jemalloc

package malloc

// NativeBackend names the allocator behind CAllocator and SimpleCAllocator:
// the C library's malloc. Build with MO_MALLOC=jemalloc (tag mo_jemalloc) to
// use jemalloc instead.
const NativeBackend = "libc"
