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

package cdc

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
)

// The existing per-table checkpoint is either an acknowledged timestamp or
// an initial snapshot intent. Only a confirmed sink round replaces the intent
// with progress. A pending snapshot always decodes to zero visible progress.
const snapshotPrefix = "snapshot:"

type snapshotBoundary struct {
	tableID uint64
	end     types.TS
}

func parseWatermark(ctx context.Context, value string) (types.TS, error) {
	p, l, ok := strings.Cut(value, "-")
	physical, pErr := strconv.ParseInt(p, 10, 64)
	logical, lErr := strconv.ParseUint(l, 10, 32)
	if !ok || pErr != nil || lErr != nil {
		return types.TS{}, moerr.NewInternalErrorf(ctx, "invalid CDC watermark %q", value)
	}
	return types.BuildTS(physical, uint32(logical)), nil
}

func decodeWatermark(ctx context.Context, value string) WatermarkResult {
	raw, pending := strings.CutPrefix(value, snapshotPrefix)
	if !pending {
		ts, err := parseWatermark(ctx, value)
		return WatermarkResult{Watermark: ts, Ok: err == nil, err: err}
	}
	id, stamp, ok := strings.Cut(raw, ":")
	tableID, err := strconv.ParseUint(id, 10, 64)
	if !ok || err != nil || tableID == 0 {
		return WatermarkResult{err: moerr.NewInternalErrorf(ctx, "invalid CDC snapshot %q", value)}
	}
	ts, err := parseWatermark(ctx, stamp)
	if err != nil || ts.IsEmpty() {
		return WatermarkResult{err: moerr.NewInternalErrorf(ctx, "invalid CDC snapshot %q", value)}
	}
	return WatermarkResult{Ok: true, snapshot: &snapshotBoundary{tableID, ts}}
}

// CommittedWatermark reports only progress acknowledged by the destination.
func CommittedWatermark(ctx context.Context, value string) (types.TS, error) {
	if value == "" { // Error-only row.
		return types.TS{}, nil
	}
	wm := decodeWatermark(ctx, value)
	return wm.Watermark, wm.err
}

func (u *CDCWatermarkUpdater) BeginSnapshot(ctx context.Context, key *WatermarkKey, tableID uint64, proposed types.TS) (types.TS, error) {
	if tableID == 0 || proposed.IsEmpty() {
		return types.TS{}, moerr.NewInternalError(ctx, "invalid CDC snapshot boundary")
	}
	ctx, cancel := context.WithTimeoutCause(ctx, 20*time.Second, moerr.CauseWatermarkUpdate)
	defer cancel()
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	value := fmt.Sprintf("%s%d:%s", snapshotPrefix, tableID, proposed.ToString())
	result, err := u.initializeWatermark(ctx, key, value, "w.watermark = '0-0'")
	if err != nil {
		return types.TS{}, err
	}
	pinned := result.snapshot
	if pinned == nil || pinned.tableID != tableID || pinned.end.GT(&proposed) {
		return types.TS{}, moerr.NewInternalErrorf(ctx, "CDC snapshot for %s does not match table %d at %s", key.String(), tableID, proposed.ToString())
	}
	return pinned.end, nil
}
