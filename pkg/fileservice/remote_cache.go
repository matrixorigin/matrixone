// Copyright 2021 - 2023 Matrix Origin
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

package fileservice

import (
	"context"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"

	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

type TargetCacheKeys map[string][]*query.RequestCacheKey

type KeyRouterFactory[T comparable] func() client.KeyRouter[T]

// RemoteCache is the cache for remote read.
type RemoteCache struct {
	// client sends the cache request to query server.
	client client.QueryClient
	// keyRouterFactory is used to set the keyRouter async.
	keyRouterFactory KeyRouterFactory[query.CacheKey]
	// keyRouter is used to find out which node we should send
	// cache request to.
	keyRouter client.KeyRouter[query.CacheKey]
	// We only init the key router for the first time.
	init sync.Once
	// allocator gives validated remote data independent ownership. When the
	// destination FileService has a MemCache, this is that cache's allocator and
	// owns the capacity reservation through cache admission.
	allocator CacheDataAllocator
}

var _ IOVectorCache = new(RemoteCache)

func NewRemoteCache(client client.QueryClient, factory KeyRouterFactory[query.CacheKey]) *RemoteCache {
	return &RemoteCache{
		client:           client,
		keyRouterFactory: factory,
		allocator:        DefaultCacheDataAllocator(),
	}
}

func (r *RemoteCache) Read(ctx context.Context, vector *IOVector) error {
	return r.readValues(ctx, vector, true)
}

func (r *RemoteCache) readValues(ctx context.Context, vector *IOVector, cacheOnly bool) error {
	if vector.Policy.Any(SkipRemoteCacheReads) {
		return nil
	}
	if r.keyRouterFactory == nil {
		return nil
	}
	r.init.Do(func() {
		r.keyRouter = r.keyRouterFactory()
	})
	if r.keyRouter == nil {
		return nil
	}

	path, err := ParsePath(vector.FilePath)
	if err != nil {
		return err
	}

	var numHit, numRead int64
	defer func() {
		metric.FSReadHitRemoteCounter.Add(float64(numHit))
		perfcounter.Update(ctx, func(c *perfcounter.CounterSet) {
			c.FileService.Cache.Read.Add(numRead)
			c.FileService.Cache.Hit.Add(numHit)
			c.FileService.Cache.Remote.Read.Add(numRead)
			c.FileService.Cache.Remote.Hit.Add(numHit)
		})
	}()

	file := cleanObjectPath(path.File) // once for all entries
	targetCacheKeys := make(TargetCacheKeys, len(vector.Entries))
	for i, entry := range vector.Entries {
		// A stream entry takes its bytes as a stream, which the remote cache does not give.
		if entry.done || entry.Size < 0 || entry.streams() {
			continue
		}

		cacheKey, eligible := vector.cacheKeyClean(file, i, cacheOnly)
		if !eligible {
			continue
		}

		target := r.keyRouter.Target(cacheKey)
		if len(target) == 0 {
			continue
		}

		if _, ok := targetCacheKeys[target]; !ok {
			targetCacheKeys[target] = make([]*query.RequestCacheKey, 0)
		}
		targetCacheKeys[target] = append(targetCacheKeys[target], &query.RequestCacheKey{
			Index:    int32(i),
			CacheKey: &cacheKey,
		})
	}

	for target, key := range targetCacheKeys {
		req := r.client.NewRequest(query.CmdMethod_GetCacheData)
		req.GetCacheDataRequest = &query.GetCacheDataRequest{
			RequestCacheKey:     key,
			MatchRepresentation: true,
		}
		requestedIndexes := make(map[int]struct{}, len(key))
		for _, cacheKey := range key {
			requestedIndexes[int(cacheKey.Index)] = struct{}{}
		}

		func(ctx context.Context) {
			ctx, cancel := context.WithTimeoutCause(ctx, time.Second*2, moerr.CauseRemoteCacheRead)
			defer cancel()
			wait := ReadWaitTrackerFromContext(ctx)
			start := wait.Start()
			resp, err := r.client.SendMessage(ctx, target, req)
			wait.Stop(start)
			if err != nil || resp == nil {
				// Do not return error here to read data from local storage.
				return
			}
			defer r.client.Release(resp)
			if resp.GetCacheDataResponse != nil && resp.GetCacheDataResponse.MatchedRepresentation {
				seen := make(map[int]struct{}, len(requestedIndexes))
				for _, cacheData := range resp.GetCacheDataResponse.ResponseCacheData {
					if cacheData == nil || cacheData.Index < 0 {
						continue
					}
					idx := int(cacheData.Index)
					if idx >= len(vector.Entries) {
						continue
					}
					if _, ok := requestedIndexes[idx]; !ok {
						continue
					}
					if _, ok := seen[idx]; ok {
						continue
					}
					if cacheData.Hit {
						entry := &vector.Entries[idx]
						expectedSize := entry.Size
						if entry.CachedDataSize > 0 {
							expectedSize = entry.CachedDataSize
						}
						if int64(len(cacheData.Data)) != expectedSize {
							continue
						}

						var data fscache.Data
						if entry.ToCacheData.Validate == nil {
							data = NewBytes(cacheData.Data)
						} else {
							// The RPC response is released below. Give validated cache
							// representations independent storage before sealing them.
							owned := entry.allocatorForDecode(r.allocator).CopyToCacheData(ctx, cacheData.Data)
							validated, validateErr := entry.ToCacheData.Validate(owned)
							if validateErr != nil || validated == nil {
								owned.Release()
								continue
							}
							data = validated
						}

						entry.done = true
						entry.CachedData = data
						entry.fromCache = r
						numHit++
					}
					seen[idx] = struct{}{}
					numRead++
				}
			}
		}(ctx)
	}
	return nil
}

func (r *RemoteCache) Update(ctx context.Context, vector *IOVector, async bool) error {
	return nil
}

func (r *RemoteCache) Flush(ctx context.Context) {}

func (r *RemoteCache) DeletePaths(ctx context.Context, paths []string) error {
	//TODO
	return nil
}

func (r *RemoteCache) Evict(ctx context.Context, done chan int64) {
}

func (r *RemoteCache) Close(ctx context.Context) {
	_ = r.client.Close()
}

func HandleRemoteRead(
	ctx context.Context, fs FileService, req *query.Request, resp *query.WrappedResponse,
) error {
	if req == nil || req.GetCacheDataRequest == nil {
		return moerr.NewInternalError(ctx, "bad request")
	}
	keys := req.GetCacheDataRequest.RequestCacheKey
	if len(keys) == 0 || keys[0] == nil || keys[0].CacheKey == nil {
		return moerr.NewInternalError(ctx, "bad request")
	}
	first := keys[0].CacheKey

	ioVec := &IOVector{
		FilePath:      first.Path,
		peerCacheKeys: keys,
	}
	ioVec.Entries = make([]IOEntry, len(keys))
	for i, k := range keys {
		if k == nil || k.CacheKey == nil || k.CacheKey.Path != first.Path {
			return moerr.NewInternalError(ctx, "bad request")
		}
		ioVec.Entries[i].Offset = k.CacheKey.Offset
		ioVec.Entries[i].Size = k.CacheKey.Sz
	}
	if !req.GetCacheDataRequest.MatchRepresentation {
		resp.GetCacheDataResponse = &query.GetCacheDataResponse{}
		return nil
	}
	if err := fs.ReadCache(ctx, ioVec); err != nil {
		ioVec.Release()
		return err
	}
	respData := make([]*query.ResponseCacheData, len(keys))
	for i, k := range keys {
		var data []byte
		if ioVec.Entries[i].CachedData != nil {
			data = ioVec.Entries[i].CachedData.Bytes()
		}
		respData[i] = &query.ResponseCacheData{
			Index: k.Index,
			Hit:   ioVec.Entries[i].fromCache != nil,
			Data:  data,
		}
	}

	resp.GetCacheDataResponse = &query.GetCacheDataResponse{
		ResponseCacheData:     respData,
		MatchedRepresentation: true,
	}
	resp.ReleaseFunc = func() { ioVec.Release() }
	return nil
}
