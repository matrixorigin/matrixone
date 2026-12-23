// Copyright 2022 Matrix Origin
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

//go:build iovector_poison

package fileservice

import (
	"context"
	"io"

	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// Test build: an entry slice that went back to the pool is filled with poisoned
// entries and is never handed out again. A reader that uses the cached data or
// the decoder of such an entry panics. One that reads only a plain field, such
// as Offset, Size or Data, does not: it sees -1 or nil.
const poisonRecycledEntries = true

type poisonedData struct{}

const poisonMessage = "IOEntry used after its vector's entries went back to the pool"

func (poisonedData) Size() int64                   { panic(poisonMessage) }
func (poisonedData) Capacity() int64               { panic(poisonMessage) }
func (poisonedData) Bytes() []byte                 { panic(poisonMessage) }
func (poisonedData) Slice(length int) fscache.Data { panic(poisonMessage) }
func (poisonedData) Retain()                       { panic(poisonMessage) }
func (poisonedData) Release()                      { panic(poisonMessage) }

func poisonedEntry() IOEntry {
	return IOEntry{
		Offset:     -1,
		Size:       -1,
		CachedData: poisonedData{},
		ToCacheData: CacheDataConstructor{
			Format: "poisoned",
			Decode: func(context.Context, io.Reader, []byte, CacheDataAllocator) (fscache.Data, error) {
				panic(poisonMessage)
			},
		},
	}
}
