// Copyright 2022 Matrix Origin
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

package disttae

import (
	"strconv"
	"unicode/utf8"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
)

type truncateRows []logtailreplay.TruncateInfo

func (rows truncateRows) MarshalLogArray(enc zapcore.ArrayEncoder) error {
	for i := range rows {
		if err := enc.AppendArray(&rows[i]); err != nil {
			return err
		}
	}
	return nil
}

const (
	truncateBatchSize = 100
	truncateColumns   = "ID,Name,PrevState,NewState,DurationNs,NewStart"
)

// The trace exporter truncates Extra at a byte boundary. Split between rows
// before encoding, so neither the name nor its surrounding JSON is cut.
func logTruncations(logger *zap.Logger, rows truncateRows, maxBytes int) {
	for len(rows) != 0 {
		n := rows.prefixLen(maxBytes)
		logger.Info("partition.state.truncate", zap.Int("count", n),
			zap.String("columns", truncateColumns), zap.Array("items", rows[:n]))
		rows = rows[n:]
	}
}

func (rows truncateRows) prefixLen(maxBytes int) int {
	if maxBytes <= 0 {
		return len(rows)
	}
	// At most 100 rows per group. A single row is indivisible even if
	// the operator configures a smaller limit than one table name.
	remaining := maxBytes - len(`{"count":100,"columns":"","items":[]}`) - len(truncateColumns)
	for i := range rows {
		remaining -= truncateRowBytes(&rows[i])
		if remaining < 0 {
			return max(1, i)
		}
	}
	return len(rows)
}

// Include brackets, separators (including the next comma), four pairs of
// quotes and both numbers. Only the table name can need JSON escaping.
func truncateRowBytes(r *logtailreplay.TruncateInfo) int {
	var digits [20]byte
	const punctuation = 2 + 5 + 8 + 1
	n := punctuation + len(r.Name) + len(r.PrevState) + len(r.NewState) + len(r.NewStart)
	n += len(strconv.AppendUint(digits[:0], r.ID, 10))
	n += len(strconv.AppendInt(digits[:0], int64(r.Duration), 10))
	for _, c := range r.Name {
		switch {
		case c == '"' || c == '\\':
			n++
		case c < ' ' || c == utf8.RuneError:
			n += 5 // at most six bytes for a JSON escape or malformed byte
		}
	}
	return n
}
