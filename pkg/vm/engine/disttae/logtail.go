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
	"context"
	"time"

	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

func consumeEntry(
	ctx context.Context,
	primarySeqnum int,
	engine *Engine,
	cache *cache.CatalogCache,
	state *logtailreplay.PartitionState,
	e *api.Entry,
	isSub bool,
	skipCatalogCache bool,
	keys ...*readutil.ClusterKeyDescriptor,
) error {
	// for test only.
	if engine.skipConsume {
		return nil
	}
	start := time.Now()
	defer func() {
		v2.LogtailUpdatePartitonConsumeLogtailOneEntryDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	var packer *types.Packer
	put := engine.packerPool.Get(&packer)
	defer put.Put()

	if state != nil {
		t0 := time.Now()
		state.HandleLogtailEntry(ctx, engine.fs, e, primarySeqnum, packer, engine.mp, keys...)
		v2.LogtailUpdatePartitonConsumeLogtailOneEntryLogtailReplayDurationHistogram.Observe(time.Since(t0).Seconds())
	}

	// Maintain catalog identities and prepared-plan metadata generations.
	if (!catalog.IsLazyCatalogTableID(e.TableId) &&
		!isPreparedMetadataTable(e.DatabaseName, e.TableName)) ||
		logtailreplay.IsMetaEntry(e.TableName) ||
		e.EntryType == api.Entry_DataObject ||
		e.EntryType == api.Entry_TombstoneObject {
		return nil
	}

	// Activation response data should only populate PartitionState; the
	// catalog cache is built later by replayCatalogCacheAt. Skip all
	// catalog-cache operations (both global DCA and per-account DCA).
	if skipCatalogCache {
		return nil
	}
	if isSub && cache != nil {
		cache = cache.WithoutActivity()
	}
	if s := engine.PushClient().lazyCatalog; !isSub && s != nil && s.idle != nil && s.idle.filteredAccounts.Load() != 0 && catalog.IsLazyCatalogTableID(e.TableId) {
		if handled, err := s.routeIdleEntry(cache, e); handled || err != nil {
			return err
		}
	}

	if engine.PushClient().dcaTryDelayEntry(isSub, cache, e) {
		return nil
	}

	lc := engine.PushClient().lazyCatalog
	if lc != nil {
		accountID, shouldDelay, err := lc.shouldDelayCatalogCacheApplyEntry(*e)
		if err != nil {
			return err
		}
		if shouldDelay && lc.delayAccountCacheApply(accountID, e.ProtoSize()+idleEntryOverhead, func() func() { return detachedCatalogApply(cache, e) }) {
			return nil
		}
	}

	engine.PushClient().applyCatalogCacheChange(func() {
		applyToCatalogCache(cache, e)
	})
	return nil
}

func applyToCatalogCache(cache *cache.CatalogCache, e *api.Entry) {
	t0 := time.Now()
	if isPreparedMetadataTable(e.DatabaseName, e.TableName) {
		if cache != nil {
			bat, _ := batch.ViewBinary(e.Bat.Bytes())
			cache.UpdatePreparedMetadata(bat)
		}
		v2.LogtailUpdatePartitonConsumeLogtailOneEntryUpdateCatalogCacheDurationHistogram.Observe(time.Since(t0).Seconds())
		return
	}
	if e.EntryType == api.Entry_Insert {
		switch e.TableId {
		case catalog.MO_TABLES_ID:
			bat, _ := batch.ViewBinary(e.Bat.Bytes())
			if cache != nil {
				cache.InsertTable(bat)
			}
		case catalog.MO_DATABASE_ID:
			bat, _ := batch.ViewBinary(e.Bat.Bytes())
			if cache != nil {
				cache.InsertDatabase(bat)
			}
		case catalog.MO_COLUMNS_ID:
			bat, _ := batch.ViewBinary(e.Bat.Bytes())
			if cache != nil {
				cache.InsertColumns(bat)
			}
		}
		v2.LogtailUpdatePartitonConsumeLogtailOneEntryUpdateCatalogCacheDurationHistogram.Observe(time.Since(t0).Seconds())
		return
	}

	switch e.TableId {
	case catalog.MO_TABLES_ID:
		if cache != nil && !logtailreplay.IsTransferredDels(e.TableName) {
			bat, _ := batch.ViewBinary(e.Bat.Bytes())
			cache.DeleteTable(bat)
		}
	case catalog.MO_DATABASE_ID:
		if cache != nil && !logtailreplay.IsTransferredDels(e.TableName) {
			bat, _ := batch.ViewBinary(e.Bat.Bytes())
			cache.DeleteDatabase(bat)
		}
	}
	v2.LogtailUpdatePartitonConsumeLogtailOneEntryUpdateCatalogCacheDurationHistogram.Observe(time.Since(t0).Seconds())
}

func isPreparedMetadataTable(databaseName, tableName string) bool {
	return databaseName == catalog.MO_CATALOG &&
		(tableName == catalog.MO_PUBS ||
			tableName == catalog.MO_SUBS ||
			tableName == catalog.MOAccountTable ||
			tableName == catalog.MO_SNAPSHOTS)
}
