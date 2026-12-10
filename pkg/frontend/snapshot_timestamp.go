// Copyright 2025 Matrix Origin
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
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
)

func snapshotTimestamp(snapshot *plan.Snapshot) timestamp.Timestamp {
	if snapshot == nil || snapshot.TS == nil {
		return timestamp.Timestamp{}
	}
	return *snapshot.TS
}

// An empty fence keeps reads in the current transaction, including its pending
// writes. A historical fence always preserves both HLC components.
func moTimestampSQL(ts timestamp.Timestamp) string {
	if ts.IsEmpty() {
		return ""
	}
	return " " + tree.StringWithOpts(newMoTimestampHint(ts), dialect.MYSQL, tree.WithSingleQuoteString())
}

// A generated SI read fence must retain both HLC components. Numeric hints
// remain valid for physical-only RC fences; MO_TS already accepts the full HLC
// debug string when a logical component is present.
func newMoTimestampHint(snapshotTS timestamp.Timestamp) *tree.AtTimeStamp {
	if snapshotTS.LogicalTime != 0 {
		value := snapshotTS.DebugString()
		return &tree.AtTimeStamp{Type: tree.ATMOTIMESTAMP, Expr: tree.NewNumVal(value, value, false, tree.P_char)}
	}
	origin := strconv.FormatInt(snapshotTS.PhysicalTime, 10)
	return &tree.AtTimeStamp{
		Type: tree.ATMOTIMESTAMP,
		Expr: tree.NewNumVal[int64](snapshotTS.PhysicalTime, origin, false, tree.P_int64),
	}
}
