// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package gc

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
)

func MergeCheckpoint(
	ctx context.Context,
	taskName string,
	sid string,
	ckpEntries []*checkpoint.CheckpointEntry,
	bf *bloomfilter.BloomFilter,
	end *types.TS,
	client checkpoint.Runner,
	pool *mpool.MPool,
	fs fileservice.FileService,
) (deleteFiles, newFiles []string, checkpointEntry *checkpoint.CheckpointEntry, rows int, err error) {
	datas := make([]*logtail.CKPReader, 0)
	deleteFiles = make([]string, 0)
	for _, ckpEntry := range ckpEntries {
		select {
		case <-ctx.Done():
			err = context.Cause(ctx)
			return
		default:
		}
		logutil.Info(
			"GC-Merge-Checkpoint",
			zap.String("task", taskName),
			zap.String("entry", ckpEntry.String()),
		)
		var data *logtail.CKPReader
		var locations map[string]objectio.Location
		if _, data, err = logtail.LoadCheckpointEntriesFromKey(
			ctx,
			sid,
			fs,
			ckpEntry.GetLocation(),
			ckpEntry.GetVersion(),
			nil,
			&types.TS{},
		); err != nil {
			return
		}
		datas = append(datas, data)
		var nameMeta string
		if ckpEntry.GetType() == checkpoint.ET_Compacted {
			nameMeta = ioutil.EncodeCompactCKPMetadataFullName(
				ckpEntry.GetStart(), ckpEntry.GetEnd(),
			)
		} else {
			nameMeta = ioutil.EncodeCKPMetadataFullName(
				ckpEntry.GetStart(), ckpEntry.GetEnd(),
			)
		}

		// add checkpoint metafile(ckp/mete_ts-ts.ckp...) to deleteFiles
		deleteFiles = append(deleteFiles, nameMeta)
		// add checkpoint idx file to deleteFiles
		deleteFiles = append(deleteFiles, ckpEntry.GetLocation().Name().String())
		locations, err = logtail.LoadCheckpointLocations(
			ctx, sid, data,
		)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
				deleteFiles = append(deleteFiles, nameMeta)
				continue
			}
			return
		}

		for name := range locations {
			deleteFiles = append(deleteFiles, name)
		}

		tableIDLocations := ckpEntry.GetTableIDLocation()
		for i := 0; i < tableIDLocations.Len(); i++ {
			location := tableIDLocations.Get(i)
			deleteFiles = append(deleteFiles, location.Name().String())
		}

	}
	if len(datas) == 0 {
		return
	}

	newFiles = make([]string, 0)

	// merge objects referenced by snapshot and pitr, one block at a time
	sinker := ckputil.NewDataSinker(pool, fs)
	defer sinker.Close()
	for _, data := range datas {
		var kept int
		if kept, err = filterCheckpoint(ctx, data, bf, sinker, pool); err != nil {
			return
		}
		rows += kept
	}

	ckpWriter := logtail.NewCheckpointDataWithSinker(sinker, pool)
	var location objectio.Location
	var files []string
	if location, files, err = ckpWriter.Sync(ctx, fs); err != nil {
		return
	}

	newFiles = append(newFiles, files...)
	bat := checkpoint.NewMetadataBatch()
	var cptLocation objectio.LocationSlice
	defer bat.Close()
	for _, col := range []struct {
		attr string
		val  any
	}{
		{checkpoint.CheckpointAttr_StartTS, ckpEntries[0].GetStart()},
		{checkpoint.CheckpointAttr_EndTS, *end},
		{checkpoint.CheckpointAttr_MetaLocation, []byte(location)},
		{checkpoint.CheckpointAttr_EntryType, false},
		{checkpoint.CheckpointAttr_Version, logtail.CheckpointCurrentVersion},
		{checkpoint.CheckpointAttr_AllLocations, []byte(location)},
		{checkpoint.CheckpointAttr_CheckpointLSN, uint64(0)},
		{checkpoint.CheckpointAttr_TruncateLSN, uint64(0)},
		{checkpoint.CheckpointAttr_Type, int8(checkpoint.ET_Compacted)},
		{checkpoint.CheckpointAttr_TableIDLocation, []byte(cptLocation)},
	} {
		vec := checkpoint.MetadataVector(bat, col.attr)
		if err = vector.AppendAny(vec, col.val, false, vec.MPool()); err != nil {
			return
		}
	}
	name := ioutil.EncodeCompactCKPMetadataFullName(ckpEntries[0].GetStart(), *end)
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterCheckpoint, name, fs)
	if err != nil {
		return
	}
	if _, err = writer.Write(bat.AsBatch()); err != nil {
		return
	}

	// TODO: checkpoint entry should maintain the location
	_, err = writer.WriteEnd(ctx)
	if err != nil {
		return
	}
	_, tsFile := ioutil.TryDecodeTSRangeFile(name)
	client.AddCheckpointMetaFile(tsFile.GetName())
	checkpointEntry = checkpoint.NewCheckpointEntry("", ckpEntries[0].GetStart(), *end, checkpoint.ET_Compacted)
	checkpointEntry.SetLocation(location, location)
	checkpointEntry.SetLSN(ckpEntries[len(ckpEntries)-1].LSN(), ckpEntries[len(ckpEntries)-1].GetTruncateLsn())
	checkpointEntry.SetState(checkpoint.ST_Finished)
	checkpointEntry.SetVersion(logtail.CheckpointCurrentVersion)
	newFiles = append(newFiles, name)
	return
}

// filterCheckpoint writes the objects of a checkpoint that are in bf to the sinker,
// and returns their number.
func filterCheckpoint(
	ctx context.Context, data *logtail.CKPReader, bf *bloomfilter.BloomFilter, sinker *ioutil.Sinker, pool *mpool.MPool,
) (rows int, err error) {
	block := ckputil.MakeDataScanTableIDBatch(pool)
	defer block.Clean(pool)
	kept := ckputil.NewObjectListBatch(pool)
	defer kept.Clean(pool)
	for {
		if ctx.Err() != nil {
			return rows, context.Cause(ctx)
		}
		block.CleanOnlyData()
		if end, err := data.Read(ctx, block, pool); end || err != nil {
			return rows, err
		}
		kept.CleanOnlyData()
		bf.Test(block.Vecs[ckputil.TableObjectsAttr_ID_Idx], func(exists bool, i int) {
			if exists {
				appendValToBatchForObjectListBatch(block, kept, i, pool)
			}
		})
		if kept.RowCount() == 0 {
			continue
		}
		if err := sinker.Write(ctx, kept); err != nil {
			return rows, err
		}
		rows += kept.RowCount()
	}
}

func appendValToBatchForObjectListBatch(src, dst *batch.Batch, row int, mp *mpool.MPool) {
	if src.Vecs[ckputil.TableObjectsAttr_Accout_Idx].IsNull(uint64(row)) {
		vector.AppendFixed(dst.Vecs[ckputil.TableObjectsAttr_Accout_Idx], uint32(0), true, mp)
	} else {
		account := vector.GetFixedAtNoTypeCheck[uint32](src.Vecs[ckputil.TableObjectsAttr_Accout_Idx], row)
		vector.AppendFixed(dst.Vecs[ckputil.TableObjectsAttr_Accout_Idx], account, false, mp)
	}
	db := vector.GetFixedAtNoTypeCheck[uint64](src.Vecs[ckputil.TableObjectsAttr_DB_Idx], row)
	vector.AppendFixed(dst.Vecs[ckputil.TableObjectsAttr_DB_Idx], db, false, mp)
	tbl := vector.GetFixedAtNoTypeCheck[uint64](src.Vecs[ckputil.TableObjectsAttr_Table_Idx], row)
	vector.AppendFixed(dst.Vecs[ckputil.TableObjectsAttr_Table_Idx], tbl, false, mp)
	objType := vector.GetFixedAtNoTypeCheck[int8](src.Vecs[ckputil.TableObjectsAttr_ObjectType_Idx], row)
	vector.AppendFixed(dst.Vecs[ckputil.TableObjectsAttr_ObjectType_Idx], objType, false, mp)
	stats := src.Vecs[ckputil.TableObjectsAttr_ID_Idx].GetBytesAt(row)
	vector.AppendBytes(dst.Vecs[ckputil.TableObjectsAttr_ID_Idx], stats, false, mp)
	createAt := vector.GetFixedAtNoTypeCheck[types.TS](src.Vecs[ckputil.TableObjectsAttr_CreateTS_Idx], row)
	vector.AppendFixed(dst.Vecs[ckputil.TableObjectsAttr_CreateTS_Idx], createAt, false, mp)
	deleteAt := vector.GetFixedAtNoTypeCheck[types.TS](src.Vecs[ckputil.TableObjectsAttr_DeleteTS_Idx], row)
	vector.AppendFixed(dst.Vecs[ckputil.TableObjectsAttr_DeleteTS_Idx], deleteAt, false, mp)
	cluster := src.Vecs[ckputil.TableObjectsAttr_Cluster_Idx].GetBytesAt(row)
	vector.AppendBytes(dst.Vecs[ckputil.TableObjectsAttr_Cluster_Idx], cluster, false, mp)
	dst.SetRowCount(dst.Vecs[0].Length())
}
func getCheckpointLocation(
	ctx context.Context,
	checkpoint *checkpoint.CheckpointEntry,
	service fileservice.FileService) ([]string, error) {
	reader := logtail.NewCKPReader(
		checkpoint.GetVersion(),
		checkpoint.GetLocation(),
		engine.CheckpointAllocator,
		service,
	)
	if err := reader.ReadMeta(ctx); err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			return nil, nil
		}
		return nil, err
	}
	files := make([]string, 0)
	files = append(files, checkpoint.GetLocation().Name().UnsafeString())
	tableIDLocations := checkpoint.GetTableIDLocation()
	for i := 0; i < tableIDLocations.Len(); i++ {
		location := tableIDLocations.Get(i)
		files = append(files, location.Name().UnsafeString())
	}

	for _, loc := range reader.GetLocations() {
		files = append(files, loc.Name().UnsafeString())
	}
	return files, nil
}
