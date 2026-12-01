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

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPinnedItem(t *testing.T) {
	released := 0
	helper := &RefHelper{OnZeroCB: func() { released++ }}
	require.False(t, helper.RefIfHasRef())
	helper.Ref()
	require.True(t, helper.RefIfHasRef())
	item := PinnedItem[IRef]{Val: helper}
	require.Equal(t, IRef(helper), item.Item())
	item.Close()
	require.Equal(t, 0, released)
	helper.Unref()
	require.Equal(t, 1, released)
}
