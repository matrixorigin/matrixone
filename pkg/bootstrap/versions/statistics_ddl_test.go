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

package versions

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHistoricalStatisticsDDLMatchesShippedSQL(t *testing.T) {
	// The digest is from the complete SQL emitted at the offset-6 base,
	// including the literal temporary-table filter.
	require.Equal(t, "33e14cf0b57802bd373346415042cab96569c212e8e7280b5d0823c4cb62a333",
		fmt.Sprintf("%x", sha256.Sum256([]byte(HistoricalStatisticsDDL))))
}
