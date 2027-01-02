// Copyright 2021 - 2022 Matrix Origin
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

package tree

import "github.com/matrixorigin/matrixone/pkg/common/reuse"

// A leaf owns no pooled children. Other nodes supply a reset method that
// releases their children before clearing the parent.
func registerLeaf[T any, P reuse.ReusableObject[T]]() {
	registerNode[T](func(p P) {
		var zero T
		*p = zero
	})
}

func registerNode[T any, P reuse.ReusableObject[T]](reset func(P)) {
	reuse.CreatePool[T](func() P { return new(T) }, reset, reuse.DefaultOptions[T, P]())
}
