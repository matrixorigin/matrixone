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

package version

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCNCompatibilityID(t *testing.T) {
	original := CommitID
	t.Cleanup(func() { CommitID = original })

	CommitID = ""
	id := CNCompatibilityID()
	require.NotEmpty(t, id)
	require.Equal(t, id, CNCompatibilityID())
	require.Empty(t, CommitID)

	CommitID = "6c05e42"
	require.Equal(t, CommitID, CNCompatibilityID())
	require.NotEqual(t, id, CNCompatibilityID())
}
