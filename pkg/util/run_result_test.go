// Copyright 2023 Matrix Origin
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

package util

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSetUpdateRows(t *testing.T) {
	var r RunResult
	r.SetUpdateRows(2, 1, false)
	require.EqualValues(t, 1, r.AffectRows)
	require.Equal(t, &UpdateRows{Matched: 2, Changed: 1}, r.Update)
	r.SetUpdateRows(2, 1, true)
	require.EqualValues(t, 2, r.AffectRows)
	require.Equal(t, &UpdateRows{Matched: 2, Changed: 1}, r.Update)
	r.SetUpdateRows(0, 0, false)
	require.Zero(t, r.AffectRows)
	require.Equal(t, &UpdateRows{}, r.Update)
}
