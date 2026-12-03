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

package ivfflat

import (
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/ivfflat/storage"
)

type Storage = storage.Storage

const MaxSquaredNormF32 = storage.MaxSquaredNormF32
const MaxSquaredNormF64 = storage.MaxSquaredNormF64

func NewStorage(base types.T, q string, min, max float64, bounded bool) Storage {
	return storage.NewStorage(base, q, min, max, bounded)
}

func CheckQuery[T types.RealNumbers](s Storage, query []T) error {
	return storage.CheckQuery(s, query)
}
