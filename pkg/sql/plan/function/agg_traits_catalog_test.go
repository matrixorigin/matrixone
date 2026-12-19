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

package function

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/sql/colexec/aggexec"
	"github.com/stretchr/testify/require"
)

// TestEveryBuiltinAggregateHasTraits: an aggregate without traits gets the
// conservative ones (input order kept, one stage), which would silently slow
// a new builtin's plans. Every catalog aggregate, at every overload, must
// have its own entry.
func TestEveryBuiltinAggregateHasTraits(t *testing.T) {
	unknown := aggexec.TraitsOf(-1)
	for _, fn := range supportedAggInNewFramework {
		if fn.functionId == UDA {
			// A user-defined aggregate's traits depend on its definition:
			// it takes the traits that keep any plan correct.
			continue
		}
		for _, o := range fn.Overloads {
			id := EncodeOverloadID(int32(fn.functionId), int32(o.overloadId))
			require.NotEqual(t, unknown, aggexec.TraitsOf(id),
				"aggregate function %d overload %d has no traits", fn.functionId, o.overloadId)
		}
	}
}

func TestAggregateIDByName(t *testing.T) {
	id, ok := AggregateIDByName("group_concat")
	require.True(t, ok)
	require.Equal(t, aggexec.AggIdOfGroupConcat, id)
	id, ok = AggregateIDByName("sum")
	require.True(t, ok)
	require.Equal(t, aggexec.AggIdOfSum, id)
	// Scalar functions and unknown names are no aggregates.
	_, ok = AggregateIDByName("abs")
	require.False(t, ok)
	_, ok = AggregateIDByName("no_such_function")
	require.False(t, ok)
}
