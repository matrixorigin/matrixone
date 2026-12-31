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
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
)

func TestTruncateLogByteLimit(t *testing.T) {
	names := []string{"orders", strings.Repeat("表", 60), strings.Repeat("\"\\\n\x01", 16)}
	rows := make(truncateRows, truncateBatchSize)
	for i := range rows {
		rows[i] = logtailreplay.TruncateInfo{
			ID: math.MaxUint64 - uint64(i), Name: names[i%len(names)],
			PrevState: "0xc001002000", NewState: "0xc001002400",
			Duration: time.Duration(math.MaxInt64), NewStart: "1800000000000000000-123",
		}
	}

	for _, limit := range []int{0, 512, 16 << 10} {
		var out bytes.Buffer
		enc := zapcore.NewJSONEncoder(zapcore.EncoderConfig{})
		logger := zap.New(zapcore.NewCore(enc, zapcore.AddSync(&out), zap.InfoLevel))
		logTruncations(logger, rows, limit)
		entries := bytes.Split(bytes.TrimSpace(out.Bytes()), []byte{'\n'})
		if limit == 0 {
			require.Len(t, entries, 1)
		} else {
			require.Greater(t, len(entries), 1)
		}
		seen := 0
		for _, entry := range entries {
			if limit > 0 {
				require.LessOrEqual(t, len(entry), limit)
			}
			var batch struct {
				Count   int
				Columns string
				Items   [][]json.RawMessage
			}
			require.NoError(t, json.Unmarshal(entry, &batch))
			require.Equal(t, truncateColumns, batch.Columns)
			require.NotEmpty(t, batch.Items)
			require.Len(t, batch.Items, batch.Count)
			for _, item := range batch.Items {
				require.Len(t, item, 6)
				require.Less(t, seen, len(rows))
				var id uint64
				var name string
				require.NoError(t, json.Unmarshal(item[0], &id))
				require.NoError(t, json.Unmarshal(item[1], &name))
				require.Equal(t, rows[seen].ID, id)
				require.Equal(t, rows[seen].Name, name)
				seen++
			}
		}
		require.Equal(t, len(rows), seen)
	}
	// A limit below one row must still make progress and keep the row intact.
	require.Equal(t, 1, rows.prefixLen(1))
}
