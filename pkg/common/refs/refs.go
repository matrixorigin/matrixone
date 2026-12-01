// Copyright 2021 Matrix Origin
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

package refs

type PinnedItem[T IRef] struct {
	Val T
}

func (item *PinnedItem[T]) Close() {
	item.Val.Unref()
}

func (item *PinnedItem[T]) Item() T { return item.Val }

// IRef is the general representation of the resources
// that should be managed with a reference count.
// Once the reference count reached 0, the OnZeroCB
// would be called.
type IRef interface {
	RefCount() int64
	// RefIfHasRef increment refcnt if existing cnt > 0 and return true,
	// return false if cnt is zero. Note: the update is atomic
	RefIfHasRef() bool
	Ref()
	Unref()
}

type OnZeroCB func()

// RefHelper is a Count that runs OnZeroCB when the last reference is dropped.
// Ref also adds the first reference.
type RefHelper struct {
	refs     Count
	OnZeroCB OnZeroCB
}

func (helper *RefHelper) RefCount() int64 {
	return int64(helper.refs.Load())
}

func (helper *RefHelper) Ref() {
	helper.refs.Add(1)
}

func (helper *RefHelper) RefIfHasRef() bool {
	return helper.refs.TryRetain()
}

func (helper *RefHelper) Unref() {
	if helper.refs.Release() && helper.OnZeroCB != nil {
		helper.OnZeroCB()
	}
}
