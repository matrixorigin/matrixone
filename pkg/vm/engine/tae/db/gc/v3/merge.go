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
	"errors"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/bloomfilter"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/ckputil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/containers"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"go.uber.org/zap"
)

// MergeCheckpoint streams the retained rows into a single checkpoint. collect
// observes borrowed batches. Its results must only be applied after success.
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
	collect func(*batch.Batch),
) (deleteFiles, newFiles []string, checkpointEntry *checkpoint.CheckpointEntry, err error) {
	if len(ckpEntries) == 0 {
		return
	}
	sinker := ckputil.NewDataSinker(pool, fs, ioutil.WithByteBoundedRuns(), ioutil.WithUnpublishedRunCleanup())
	defer func() {
		if closeErr := sinker.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	var keep []int64
	writeRetained := func(data *batch.Batch) error {
		keep = keep[:0]
		bf.Test(data.Vecs[ckputil.TableObjectsAttr_ID_Idx], func(exists bool, i int) {
			if exists {
				keep = append(keep, int64(i))
			}
		})
		if len(keep) == 0 {
			return nil
		}
		// The reader adds a physical row ID after the persisted columns.
		rows := batch.Batch{
			Attrs: ckputil.TableObjectsAttrs,
			Vecs:  data.Vecs[:ckputil.TableObjectsAttr_PhysicalAddr_Idx],
		}
		rows.SetRowCount(data.RowCount())
		rows.Shrink(keep, false)
		if err := sinker.Write(ctx, &rows); err != nil {
			return err
		}
		collect(&rows)
		return nil
	}
	for _, entry := range ckpEntries {
		logutil.Info("GC-Merge-Checkpoint", zap.String("task", taskName), zap.String("entry", entry.String()))
		reader, readErr := logtail.GetCheckpointReader(ctx, sid, fs, entry.GetLocation(), entry.GetVersion())
		if readErr != nil {
			return nil, nil, nil, readErr
		}
		if err = reader.ForEachBatch(ctx, writeRetained); err != nil {
			return nil, nil, nil, err
		}

		var nameMeta string
		if entry.GetType() == checkpoint.ET_Compacted {
			nameMeta = ioutil.EncodeCompactCKPMetadataFullName(entry.GetStart(), entry.GetEnd())
		} else {
			nameMeta = ioutil.EncodeCKPMetadataFullName(entry.GetStart(), entry.GetEnd())
		}
		deleteFiles = append(deleteFiles, nameMeta)
		deleteFiles = appendCheckpointFiles(deleteFiles, entry, reader)
	}
	ckpWriter := logtail.NewCheckpointDataWithSinker(sinker, pool)
	var location objectio.Location
	var files []string
	if location, files, err = ckpWriter.Sync(ctx, fs); err != nil {
		return
	}

	// Sync transfers the data files and their range index to this merge.
	files = append(files, location.Name().String())
	start := ckpEntries[0].GetStart()
	name := ioutil.EncodeCompactCKPMetadataFullName(start, *end)
	if err = writeCompactedMeta(ctx, fs, name, start, *end, location); err != nil {
		if cleanupErr := cleanupFailedMerge(ctx, fs, name, files, err); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		}
		return nil, nil, nil, err
	}
	_, tsFile := ioutil.TryDecodeTSRangeFile(name)
	client.AddCheckpointMetaFile(tsFile.GetName())
	checkpointEntry = checkpoint.NewCheckpointEntry("", start, *end, checkpoint.ET_Compacted)
	checkpointEntry.SetLocation(location, location)
	checkpointEntry.SetLSN(ckpEntries[len(ckpEntries)-1].LSN(), ckpEntries[len(ckpEntries)-1].GetTruncateLsn())
	checkpointEntry.SetState(checkpoint.ST_Finished)
	checkpointEntry.SetVersion(logtail.CheckpointCurrentVersion)
	newFiles = append(files, name)
	return
}

func writeCompactedMeta(
	ctx context.Context, fs fileservice.FileService, name string, start, end types.TS, location objectio.Location,
) error {
	bat := makeBatchFromSchema(checkpoint.CheckpointSchema)
	var cptLocation objectio.LocationSlice
	bat.GetVectorByName(checkpoint.CheckpointAttr_StartTS).Append(start, false)
	bat.GetVectorByName(checkpoint.CheckpointAttr_EndTS).Append(end, false)
	bat.GetVectorByName(checkpoint.CheckpointAttr_MetaLocation).Append([]byte(location), false)
	bat.GetVectorByName(checkpoint.CheckpointAttr_EntryType).Append(false, false)
	bat.GetVectorByName(checkpoint.CheckpointAttr_Version).Append(logtail.CheckpointCurrentVersion, false)
	bat.GetVectorByName(checkpoint.CheckpointAttr_AllLocations).Append([]byte(location), false)
	bat.GetVectorByName(checkpoint.CheckpointAttr_CheckpointLSN).Append(uint64(0), false)
	bat.GetVectorByName(checkpoint.CheckpointAttr_TruncateLSN).Append(uint64(0), false)
	bat.GetVectorByName(checkpoint.CheckpointAttr_Type).Append(int8(checkpoint.ET_Compacted), false)
	bat.GetVectorByName(checkpoint.CheckpointAttr_TableIDLocation).Append([]byte(cptLocation), false)
	defer bat.Close()
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterCheckpoint, name, fs)
	if err != nil {
		return err
	}
	if _, err = writer.Write(containers.ToCNBatch(bat)); err != nil {
		return err
	}
	policy := fileservice.GetFileServicePolicy(ctx) | fileservice.ReportAmbiguousWrites
	_, err = writer.WriteEnd(fileservice.WithFileServicePolicy(ctx, policy))
	return err
}

// A late PUT can publish the manifest after a negative Stat. Keep its files,
// as well as those of a visible manifest or one we cannot inspect.
func cleanupFailedMerge(ctx context.Context, fs fileservice.FileService, name string, files []string, cause error) error {
	if errors.Is(cause, fileservice.ErrWriteOutcomeUnknown) {
		return nil
	}
	ctx = context.WithoutCancel(ctx)
	statCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	_, err := fs.StatFile(statCtx, name)
	cancel()
	if !moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		return err
	}
	policy := fileservice.GetFileServicePolicy(ctx) | fileservice.ReportDeleteErrors
	_, err = ioutil.DeleteUnpublishedObjects(fileservice.WithFileServicePolicy(ctx, policy), fs, files...)
	return err
}

func makeBatchFromSchema(schema *catalog.Schema) *containers.Batch {
	bat := containers.NewBatch()
	// Types() is not used, then empty schema can also be handled here
	typs := schema.AllTypes()
	attrs := schema.AllNames()
	for i, attr := range attrs {
		if attr == catalog.PhyAddrColumnName {
			continue
		}
		bat.AddVector(attr, containers.MakeVector(typs[i], common.CheckpointAllocator))
	}
	return bat
}

func getCheckpointLocation(
	ctx context.Context,
	checkpoint *checkpoint.CheckpointEntry,
	service fileservice.FileService) ([]string, error) {
	reader := logtail.NewCKPReader(
		checkpoint.GetVersion(),
		checkpoint.GetLocation(),
		common.CheckpointAllocator,
		service,
	)
	if err := reader.ReadMeta(ctx); err != nil {
		if moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
			return nil, nil
		}
		return nil, err
	}
	return appendCheckpointFiles(nil, checkpoint, reader), nil
}

func appendCheckpointFiles(files []string, entry *checkpoint.CheckpointEntry, reader *logtail.CKPReader) []string {
	files = append(files, entry.GetLocation().Name().String())
	tableIDs := entry.GetTableIDLocation()
	for i := 0; i < tableIDs.Len(); i++ {
		files = append(files, tableIDs.Get(i).Name().String())
	}
	reader.ForEachFile(func(loc objectio.Location) {
		files = append(files, loc.Name().String())
	})
	return files
}
