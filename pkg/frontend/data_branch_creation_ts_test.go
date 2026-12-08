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

package frontend

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func TestPackMoDatabaseCPKey(t *testing.T) {
	packedKey := packMoDatabaseCPKey(42, "bench_db")

	packer := types.NewPacker()
	defer packer.Close()
	packer.EncodeUint32(42)
	packer.EncodeStringType([]byte("bench_db"))

	require.Equal(t, packer.Bytes(), packedKey)
}

func TestDatabaseCreatedTimeToCollectLowerBound(t *testing.T) {
	createdTime := types.UnixMicroToTimestamp(1234567)

	lowerBound, err := databaseCreatedTimeToCollectLowerBound(createdTime)
	require.NoError(t, err)

	require.Equal(t, types.BuildTS(1234567*1000, 0).Prev(), lowerBound)
}
