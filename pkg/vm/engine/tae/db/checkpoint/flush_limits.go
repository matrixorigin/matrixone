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

package checkpoint

import (
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

var (
	// RuntimeOverallFlushMemCap is the total size of the mutable objects that
	// the flusher takes as full memory pressure.
	RuntimeOverallFlushMemCap atomic.Uint64

	// FlushMemCapacity is the size of a table's mutable objects above which
	// the table is flushed.
	FlushMemCapacity atomic.Int32
)

func init() {
	FlushMemCapacity.Store(20 * mpool.MB)
}
