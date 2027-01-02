// Copyright 2024 Matrix Origin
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

package malloc

import (
	"sync"
)

type ClosureDeallocator[T any, P interface {
	*T
	TraitHolder
}] struct {
	argument T
	owner    *ClosureDeallocatorPool[T, P]
}

func (a *ClosureDeallocator[T, P]) SetArgument(arg T) {
	a.argument = arg
}

func (a *ClosureDeallocator[T, P]) Deallocate() {
	a.owner.deallocate(NoHints, &a.argument)
	a.owner.pool.Put(a)
}

func (a *ClosureDeallocator[T, P]) As(target Trait) bool {
	return P(&a.argument).As(target)
}

type ClosureDeallocatorPool[T any, P interface {
	*T
	TraitHolder
}] struct {
	pool       sync.Pool
	deallocate func(Hints, *T)
}

func NewClosureDeallocatorPool[T any, P interface {
	*T
	TraitHolder
}](
	deallocateFunc func(Hints, *T),
) *ClosureDeallocatorPool[T, P] {
	ret := &ClosureDeallocatorPool[T, P]{deallocate: deallocateFunc}
	ret.pool.New = func() any {
		return &ClosureDeallocator[T, P]{owner: ret}
	}
	return ret
}

func (c *ClosureDeallocatorPool[T, P]) Get(args T) Deallocator {
	closure := c.pool.Get().(*ClosureDeallocator[T, P])
	closure.SetArgument(args)
	return closure
}

func (c *ClosureDeallocatorPool[T, P]) Get2(fn func(*T) T) Deallocator {
	closure := c.pool.Get().(*ClosureDeallocator[T, P])
	closure.SetArgument(fn(&closure.argument))
	return closure
}
