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

package hashjoin

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A reader learns "the list has a row" as soon as one bucket reports a row,
// waits until every bucket is done otherwise, and never blocks past a
// cancelled query. The reporting methods are safe on a nil ListFacts.
func TestListFacts(t *testing.T) {
	ctx := context.Background()

	f := NewListFacts(3)
	f.SawRow()
	require.True(t, f.HasRows(ctx))
	f.Done()
	f.SawRow()
	require.True(t, f.HasRows(ctx))

	f = NewListFacts(2)
	got := make(chan bool, 1)
	go func() { got <- f.HasRows(ctx) }()
	f.Done()
	select {
	case <-got:
		t.Fatal("a reader must wait for every bucket")
	case <-time.After(20 * time.Millisecond):
	}
	f.Done()
	require.False(t, <-got)

	f = NewListFacts(2)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.False(t, f.HasRows(cancelled))

	var none *ListFacts
	none.SawRow()
	none.Done()
}
