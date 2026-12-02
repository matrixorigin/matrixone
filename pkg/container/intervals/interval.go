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

package intervals

import (
	"fmt"

	"github.com/matrixorigin/matrixone/pkg/common/util"
)

type ClosedInterval struct {
	Start, End uint64
}

const (
	CloseIntervalSize int64 = 16
)

func EncodeCloseInterval(i *ClosedInterval) []byte {
	return util.UnsafeToBytes(i)
}

func (i *ClosedInterval) String() string {
	return fmt.Sprintf("[%d,%d]", i.Start, i.End)
}

func (i *ClosedInterval) Contains(o ClosedInterval) bool {
	if i == nil {
		return false
	}
	return i.Start <= o.Start && i.End >= o.End
}

func (i *ClosedInterval) Uint64Contains(start, end uint64) bool {
	if i == nil {
		return false
	}
	return i.Start <= start && i.End >= end
}

func (i *ClosedInterval) TryMerge(o ClosedInterval) bool {
	if o.Start > i.End+1 || i.Start > o.End+1 {
		return false
	}
	if i.Start > o.Start {
		i.Start = o.Start
	}
	if i.End < o.End {
		i.End = o.End
	}

	return true
}
