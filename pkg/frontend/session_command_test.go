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

package frontend

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestChangeUserNames(t *testing.T) {
	// The authentication field is length-prefixed, so embedded zeros
	// cannot terminate it early and move the selected database.
	packet := []byte("alice\x00\x03a\x00bdb\x00\x2d\x00mysql_native_password\x00")
	user, db, ok := changeUserNames(packet)
	require.True(t, ok)
	require.Equal(t, "alice", user)
	require.Equal(t, "db", db)
	for i := range packet {
		_, _, ok := changeUserNames(packet[:i])
		require.False(t, ok, "prefix length %d", i)
	}
}
