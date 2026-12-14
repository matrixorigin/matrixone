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

package logtail

import (
	"fmt"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
)

const (
	dataInsBatch int8 = iota
	dataDelBatch
	dbInsBatch
	dbDelBatch
	tblInsBatch
	tblDelBatch
	columnInsBatch
	columnDelBatch
	dataObjectInfoBatch
	tombstoneObjectInfoBatch
	batchTotalNum
)

type TxnLogtailRespBuilder struct {
	rt                        *dbutils.Runtime
	currDBName, currTableName string
	currDBID, currTableID     uint64
	currentAccID              uint32
	currentPkSeqnum           uint32
	txn                       txnif.AsyncTxn

	batches []*batch.BatchWithDeletes
	// attrs names the columns of batches.
	attrs [][]string

	logtails       *[]logtail.TableLogtail
	currentLogtail *logtail.TableLogtail

	batchToClose []*batch.BatchWithDeletes
	insertBatch  *roaring.Bitmap
}

func NewTxnLogtailRespBuilder(rt *dbutils.Runtime) *TxnLogtailRespBuilder {
	logtails := make([]logtail.TableLogtail, 0)
	return &TxnLogtailRespBuilder{
		rt:           rt,
		batches:      make([]*batch.BatchWithDeletes, batchTotalNum),
		attrs:        make([][]string, batchTotalNum),
		logtails:     &logtails,
		batchToClose: make([]*batch.BatchWithDeletes, 0),
		insertBatch:  roaring.New(),
	}
}

func (b *TxnLogtailRespBuilder) Close() {
	for _, bat := range b.batchToClose {
		bat.Close()
	}
}

func (b *TxnLogtailRespBuilder) CollectLogtail(txn txnif.AsyncTxn) (*[]logtail.TableLogtail, func()) {
	now := time.Now()
	defer func() {
		v2.LogTailPushCollectionDurationHistogram.Observe(time.Since(now).Seconds())
	}()

	b.txn = txn
	txn.GetStore().ObserveTxn(
		b.visitDatabase,
		b.visitTable,
		b.rotateTable,
		b.visitObject,
		b.visitAppend)
	b.BuildResp()
	logtails := b.logtails
	newlogtails := make([]logtail.TableLogtail, 0)
	b.logtails = &newlogtails
	return logtails, b.Close
}

func (b *TxnLogtailRespBuilder) visitObject(iobj any) {
	obj := iobj.(*catalog.ObjectEntry).GetLatestNode()
	node := obj.GetLastMVCCNode()
	var batchIdx int8
	if obj.IsTombstone {
		batchIdx = tombstoneObjectInfoBatch
	} else {
		batchIdx = dataObjectInfoBatch
	}
	if !obj.DeletedAt.Equal(&txnif.UncommitTS) {
		if b.batches[batchIdx] == nil {
			b.batches[batchIdx] = makeRespBatchFromSchema(ObjectInfoSchema, engine.LogtailAllocator)
			b.attrs[batchIdx] = respAttrs(ObjectInfoSchema)
		}
		if err := visitObject(b.batches[batchIdx], obj, node, true, true, b.txn.GetPrepareTS()); err != nil {
			panic(err) // the visitors have no error result
		}
		return
	}

	if b.batches[batchIdx] == nil {
		b.batches[batchIdx] = makeRespBatchFromSchema(ObjectInfoSchema, engine.LogtailAllocator)
		b.attrs[batchIdx] = respAttrs(ObjectInfoSchema)
	}
	if err := visitObject(b.batches[batchIdx], obj, node, false, true, b.txn.GetPrepareTS()); err != nil {
		panic(err) // the visitors have no error result
	}
}

func (b *TxnLogtailRespBuilder) visitAppend(ibat, ischema any, isTombstone bool) {
	src := ibat.(*batch.BatchWithDeletes)
	if isTombstone {
		b.visitAppendTombstone(src)
	} else {
		b.visitAppendData(src, ischema.(*catalog.Schema))
	}
}

// cloneSmall copies the first n rows of vec into a vector of the small pool.
// The visitors have no error result, so a failed allocation panics.
func (b *TxnLogtailRespBuilder) cloneSmall(vec *vector.Vector, n int) *vector.Vector {
	cloned, err := b.rt.VectorPool.Small.CloneWindow(vec, 0, n)
	if err != nil {
		panic(err)
	}
	return cloned
}

func (b *TxnLogtailRespBuilder) visitAppendTombstone(src *batch.BatchWithDeletes) {

	mybat := batch.NewBatchWithDeletes(3)
	mybat.AddVector(
		b.cloneSmall(src.Vecs[objectio.TombstoneAttr_Rowid_Idx], src.Length()),
	)
	tsType := types.T_TS.ToType()
	commitVec := b.rt.VectorPool.Small.GetVector(&tsType)
	// the visitors have no error result
	if err := vector.AppendMultiFixed(commitVec, b.txn.GetPrepareTS(), false, src.Length(), commitVec.MPool()); err != nil {
		panic(err)
	}
	mybat.AddVector(commitVec)
	mybat.AddVector(
		b.cloneSmall(src.Vecs[objectio.TombstoneAttr_PK_Idx], src.Length()),
	)
	mybat.AddVector(
		b.cloneSmall(src.Vecs[objectio.TombstoneAttr_A_PhyAddr_Idx], src.Length()),
	)

	if b.batches[dataDelBatch] == nil {
		b.batches[dataDelBatch] = mybat
		b.attrs[dataDelBatch] = tombstoneLogtailAttrs
	} else {
		b.batches[dataDelBatch].Extend(mybat)
		mybat.Close()
	}
}
func (b *TxnLogtailRespBuilder) visitAppendData(src *batch.BatchWithDeletes, schema *catalog.Schema) {
	seqnums := schema.AllSeqnums()
	mybat := batch.NewBatchWithDeletes(len(seqnums) + 2)
	attrs := []string{catalog.PhyAddrColumnName, objectio.DefaultCommitTS_Attr}
	mybat.AddVector(
		b.cloneSmall(src.Vecs[schema.PhyAddrKey.Idx], src.Length()),
	)
	tsType := types.T_TS.ToType()
	commitVec := b.rt.VectorPool.Small.GetVector(&tsType)
	// the visitors have no error result
	if err := vector.AppendMultiFixed(commitVec, b.txn.GetPrepareTS(), false, src.Length(), commitVec.MPool()); err != nil {
		panic(err)
	}
	mybat.AddVector(commitVec)

	for _, i := range columnsBySeqnum(seqnums) {
		seqnum := seqnums[i]
		if seqnum >= objectio.SEQNUM_UPPER {
			continue
		}
		for len(mybat.Vecs) < 2+int(seqnum) {
			mybat.AppendPlaceholder()
			attrs = append(attrs, "")
		}
		vec := b.cloneSmall(src.Vecs[i], src.Length())
		mybat.AddVector(vec)
		attrs = append(attrs, schema.ColDefs[i].Name)
	}

	if b.batches[dataInsBatch] == nil {
		b.batches[dataInsBatch] = mybat
		b.attrs[dataInsBatch] = attrs
	} else {
		b.batches[dataInsBatch].Extend(mybat)
		mybat.Close()
	}
}

func (b *TxnLogtailRespBuilder) visitTable(itbl any) {
	/* push data change in mo_tables & mo_columns table */
}
func (b *TxnLogtailRespBuilder) visitDatabase(idb any) {
	/* push data change in mo_database table */
}

func (b *TxnLogtailRespBuilder) buildLogtailEntry(tid, dbid uint64, tableName, dbName string, batchIdx int8, entryType api.Entry_EntryType) {
	bat := b.batches[batchIdx]
	if bat == nil || bat.Length() == 0 {
		return
	}
	// if tid == pkgcatalog.MO_DATABASE_ID {
	// 	logutil.Infof(
	// 		"yyyyyy [txn logtail] from table %d-%s, is delete %v, batch %v @%s",
	// 		tid, tableName, delete, bat.PPString(5), b.txn.GetPrepareTS().ToString(),
	// 	)
	// }
	apiBat, err := marshalContainersBatch(bat)
	logutil.DoIfDebugEnabled(func() {
		logutil.Debugf(
			"[logtail] from table %d-%s, delete %v, batch length %d @%s",
			tid, tableName, entryType, bat.Length(), b.txn.GetPrepareTS().ToString(),
		)
	})
	if err != nil {
		panic(err)
	}
	if b.txn.GetMemo().IsFlushOrMerge &&
		entryType == api.Entry_Delete &&
		tid <= pkgcatalog.MO_TABLES_ID &&
		tableName[0] != '_' /* noraml deletes in flush or merge for mo_database or mo_tables */ {
		tableName = fmt.Sprintf("trans_del-%v", tableName)
	}

	entry := &api.Entry{
		EntryType:    entryType,
		TableId:      tid,
		TableName:    tableName,
		DatabaseId:   dbid,
		DatabaseName: dbName,
		Attrs:        b.attrs[batchIdx],
		Bat:          apiBat,
	}
	b.annotateLazyCatalogEntryAccountSummary(entry, bat)
	ts := b.txn.GetPrepareTS().ToTimestamp()
	tableID := &api.TableID{
		AccId:         b.currentAccID,
		DbId:          dbid,
		TbId:          tid,
		DbName:        b.currDBName,
		TbName:        b.currTableName,
		PrimarySeqnum: b.currentPkSeqnum,
	}
	if b.currentLogtail == nil {
		b.currentLogtail = &logtail.TableLogtail{
			Ts:       &ts,
			Table:    tableID,
			Commands: make([]api.Entry, 0),
		}
	} else {
		if tid != b.currentLogtail.Table.TbId {
			*b.logtails = append(*b.logtails, *b.currentLogtail)
			b.currentLogtail = &logtail.TableLogtail{
				Ts:       &ts,
				Table:    tableID,
				Commands: make([]api.Entry, 0),
			}
		}
	}
	b.currentLogtail.Commands = append(b.currentLogtail.Commands, *entry)
}

func (b *TxnLogtailRespBuilder) annotateLazyCatalogEntryAccountSummary(
	entry *api.Entry,
	bat *batch.BatchWithDeletes,
) {
	if entry == nil || bat == nil || !pkgcatalog.IsLazyCatalogTableID(entry.GetTableId()) {
		return
	}

	switch entry.GetEntryType() {
	case api.Entry_Insert, api.Entry_Update:
		accountID, ok := batchSingleAccountID(bat, entry.Attrs)
		if !ok {
			return
		}
		pkgcatalog.SetLazyCatalogEntryAccountSummary(entry, accountID)
	case api.Entry_Delete:
		accountID, ok := batchSingleCPKeyAccountID(bat, entry.Attrs)
		if !ok {
			return
		}
		pkgcatalog.SetLazyCatalogEntryAccountSummary(entry, accountID)
	}
}

func batchSingleAccountID(bat *batch.BatchWithDeletes, attrs []string) (uint32, bool) {
	attrIdx := pkgcatalog.FindBatchAttrIndex(attrs, pkgcatalog.SystemDBAttr_AccID)
	if attrIdx < 0 || attrIdx >= len(bat.Vecs) {
		return 0, false
	}
	v := bat.Vecs[attrIdx]
	if v == nil || v.Length() == 0 || v.HasNull() || v.GetType().Oid != types.T_uint32 || v.Length() != bat.Length() {
		return 0, false
	}
	accounts := vector.MustFixedColWithTypeCheck[uint32](v)
	if len(accounts) == 0 {
		return 0, false
	}

	first := accounts[0]
	for row := 1; row < len(accounts); row++ {
		if accounts[row] != first {
			// Mixed-account batch (e.g., from restore). Don't set
			// entry-level summary; TN filter will fall back to row-level.
			return 0, false
		}
	}
	return first, true
}

func batchSingleCPKeyAccountID(bat *batch.BatchWithDeletes, attrs []string) (uint32, bool) {
	idx := pkgcatalog.FindCatalogDeletePKIndex(attrs)
	if idx < 0 || idx >= len(bat.Vecs) {
		return 0, false
	}
	v := bat.Vecs[idx]
	if v == nil || v.Length() == 0 || v.HasNull() || !v.GetType().IsVarlen() || v.Length() != bat.Length() {
		return 0, false
	}
	var first uint32
	for row := 0; row < v.Length(); row++ {
		id, err := pkgcatalog.DecodeLazyCatalogAccountFromCPKey(v.GetBytesAt(row))
		if err != nil {
			// A summary is optional. Row-level routing will reject this key
			// on the affected lazy stream rather than panic during commit.
			return 0, false
		}
		if row == 0 {
			first = id
		} else if id != first {
			return 0, false
		}
	}
	return first, true
}

func (b *TxnLogtailRespBuilder) rotateTable(aid uint32, dbName, tableName string, dbid, tid uint64, pkSeqnum uint16) {

	b.buildLogtailEntry(b.currTableID, b.currDBID, b.currTableName, b.currDBName, dataObjectInfoBatch, api.Entry_DataObject)
	if b.batches[dataObjectInfoBatch] != nil {
		b.batchToClose = append(b.batchToClose, b.batches[dataObjectInfoBatch])
		b.batches[dataObjectInfoBatch] = nil
	}
	b.buildLogtailEntry(b.currTableID, b.currDBID, b.currTableName, b.currDBName, tombstoneObjectInfoBatch, api.Entry_TombstoneObject)
	if b.batches[tombstoneObjectInfoBatch] != nil {
		b.batchToClose = append(b.batchToClose, b.batches[tombstoneObjectInfoBatch])
		b.batches[tombstoneObjectInfoBatch] = nil
	}
	b.buildLogtailEntry(b.currTableID, b.currDBID, b.currTableName, b.currDBName, dataDelBatch, api.Entry_Delete)
	if b.batches[dataDelBatch] != nil {
		b.batchToClose = append(b.batchToClose, b.batches[dataDelBatch])
		b.batches[dataDelBatch] = nil
	}
	b.buildLogtailEntry(b.currTableID, b.currDBID, b.currTableName, b.currDBName, dataInsBatch, api.Entry_Insert)
	if b.batches[dataInsBatch] != nil {
		b.insertBatch.Add(uint32(len(b.batchToClose)))
		b.batchToClose = append(b.batchToClose, b.batches[dataInsBatch])
		b.batches[dataInsBatch] = nil
	}
	b.currentAccID = aid
	b.currTableID = tid
	b.currDBID = dbid
	b.currTableName = tableName
	b.currDBName = dbName
	b.currentPkSeqnum = uint32(pkSeqnum)
}

func (b *TxnLogtailRespBuilder) BuildResp() {
	b.buildLogtailEntry(b.currTableID, b.currDBID, b.currTableName, b.currDBName, dataObjectInfoBatch, api.Entry_DataObject)
	b.buildLogtailEntry(b.currTableID, b.currDBID, b.currTableName, b.currDBName, tombstoneObjectInfoBatch, api.Entry_TombstoneObject)
	b.buildLogtailEntry(b.currTableID, b.currDBID, b.currTableName, b.currDBName, dataDelBatch, api.Entry_Delete)
	b.buildLogtailEntry(b.currTableID, b.currDBID, b.currTableName, b.currDBName, dataInsBatch, api.Entry_Insert)

	for i := range b.batches {
		if b.batches[i] != nil {
			if int8(i) == dataInsBatch {
				b.insertBatch.Add(uint32(len(b.batchToClose)))
			}
			b.batchToClose = append(b.batchToClose, b.batches[i])
			b.batches[i] = nil
		}
	}
	if b.currentLogtail != nil {
		*b.logtails = append(*b.logtails, *b.currentLogtail)
		b.currentLogtail = nil
	}
}
