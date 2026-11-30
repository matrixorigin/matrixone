// Copyright 2021 Matrix Origin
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

package tables

import (
	"github.com/cespare/xxhash/v2"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/compute"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"go.uber.org/zap"
)

var getDuplicatedRowIDNABlkFunctions = map[types.T]dedupOpFactory{
	types.T_bool:       onFixed(getDuplicateRowIDNABlkFuncFactory(compute.CompareBool)),
	types.T_bit:        onFixed(getDuplicatedRowIDNABlkOrderedFunc[uint64]),
	types.T_int8:       onFixed(getDuplicatedRowIDNABlkOrderedFunc[int8]),
	types.T_int16:      onFixed(getDuplicatedRowIDNABlkOrderedFunc[int16]),
	types.T_int32:      onFixed(getDuplicatedRowIDNABlkOrderedFunc[int32]),
	types.T_int64:      onFixed(getDuplicatedRowIDNABlkOrderedFunc[int64]),
	types.T_uint8:      onFixed(getDuplicatedRowIDNABlkOrderedFunc[uint8]),
	types.T_uint16:     onFixed(getDuplicatedRowIDNABlkOrderedFunc[uint16]),
	types.T_uint32:     onFixed(getDuplicatedRowIDNABlkOrderedFunc[uint32]),
	types.T_uint64:     onFixed(getDuplicatedRowIDNABlkOrderedFunc[uint64]),
	types.T_float32:    onFixed(getDuplicatedRowIDNABlkOrderedFunc[float32]),
	types.T_float64:    onFixed(getDuplicatedRowIDNABlkOrderedFunc[float64]),
	types.T_timestamp:  onFixed(getDuplicatedRowIDNABlkOrderedFunc[types.Timestamp]),
	types.T_date:       onFixed(getDuplicatedRowIDNABlkOrderedFunc[types.Date]),
	types.T_time:       onFixed(getDuplicatedRowIDNABlkOrderedFunc[types.Time]),
	types.T_datetime:   onFixed(getDuplicatedRowIDNABlkOrderedFunc[types.Datetime]),
	types.T_enum:       onFixed(getDuplicatedRowIDNABlkOrderedFunc[types.Enum]),
	types.T_year:       onFixed(getDuplicatedRowIDNABlkOrderedFunc[types.MoYear]),
	types.T_decimal64:  onFixed(getDuplicateRowIDNABlkFuncFactory(types.CompareDecimal64)),
	types.T_decimal128: onFixed(getDuplicateRowIDNABlkFuncFactory(types.CompareDecimal128)),
	types.T_decimal256: onFixed(getDuplicateRowIDNABlkFuncFactory(types.CompareDecimal256)),
	types.T_TS:         onFixed(getDuplicateRowIDNABlkFuncFactory(types.CompareTSTSAligned)),
	types.T_Rowid:      onFixed(getDuplicateRowIDNABlkFuncFactory(types.CompareRowidRowidAligned)),
	types.T_Blockid:    onFixed(getDuplicateRowIDNABlkFuncFactory(types.CompareBlockidBlockidAligned)),
	types.T_uuid:       onFixed(getDuplicateRowIDNABlkFuncFactory(types.CompareUuid)),

	types.T_char:      onBytes(getDuplicatedRowIDsNABlkBytesFunc),
	types.T_varchar:   onBytes(getDuplicatedRowIDsNABlkBytesFunc),
	types.T_blob:      onBytes(getDuplicatedRowIDsNABlkBytesFunc),
	types.T_binary:    onBytes(getDuplicatedRowIDsNABlkBytesFunc),
	types.T_varbinary: onBytes(getDuplicatedRowIDsNABlkBytesFunc),
	types.T_json:      onBytes(getDuplicatedRowIDsNABlkBytesFunc),
	types.T_text:      onBytes(getDuplicatedRowIDsNABlkBytesFunc),
	types.T_datalink:  onBytes(getDuplicatedRowIDsNABlkBytesFunc),

	types.T_array_float32: onBytes(getDuplicatedRowIDsNABlkBytesFunc),
	types.T_array_float64: onBytes(getDuplicatedRowIDsNABlkBytesFunc),
}

var getRowIDAlkFunctions = map[types.T]dedupOpFactory{
	types.T_bool:       onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareBool)),
	types.T_bit:        onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[uint64])),
	types.T_int8:       onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[int8])),
	types.T_int16:      onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[int16])),
	types.T_int32:      onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[int32])),
	types.T_int64:      onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[int64])),
	types.T_uint8:      onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[uint8])),
	types.T_uint16:     onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[uint16])),
	types.T_uint32:     onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[uint32])),
	types.T_uint64:     onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[uint64])),
	types.T_float32:    onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[float32])),
	types.T_float64:    onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[float64])),
	types.T_timestamp:  onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[types.Timestamp])),
	types.T_date:       onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[types.Date])),
	types.T_time:       onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[types.Time])),
	types.T_datetime:   onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[types.Datetime])),
	types.T_enum:       onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[types.Enum])),
	types.T_year:       onFixed(getDuplicatedRowIDABlkFuncFactory(compute.CompareOrdered[types.MoYear])),
	types.T_decimal64:  onFixed(getDuplicatedRowIDABlkFuncFactory(types.CompareDecimal64)),
	types.T_decimal128: onFixed(getDuplicatedRowIDABlkFuncFactory(types.CompareDecimal128)),
	types.T_decimal256: onFixed(getDuplicatedRowIDABlkFuncFactory(types.CompareDecimal256)),
	types.T_TS:         onFixed(getDuplicatedRowIDABlkFuncFactory(types.CompareTSTSAligned)),
	types.T_Rowid:      onFixed(getDuplicatedRowIDABlkFuncFactory(types.CompareRowidRowidAligned)),
	types.T_Blockid:    onFixed(getDuplicatedRowIDABlkFuncFactory(types.CompareBlockidBlockidAligned)),
	types.T_uuid:       onFixed(getDuplicatedRowIDABlkFuncFactory(types.CompareUuid)),

	types.T_char:      onBytes(getDuplicatedRowIDABlkBytesFunc),
	types.T_varchar:   onBytes(getDuplicatedRowIDABlkBytesFunc),
	types.T_blob:      onBytes(getDuplicatedRowIDABlkBytesFunc),
	types.T_binary:    onBytes(getDuplicatedRowIDABlkBytesFunc),
	types.T_varbinary: onBytes(getDuplicatedRowIDABlkBytesFunc),
	types.T_json:      onBytes(getDuplicatedRowIDABlkBytesFunc),
	types.T_text:      onBytes(getDuplicatedRowIDABlkBytesFunc),
	types.T_datalink:  onBytes(getDuplicatedRowIDABlkBytesFunc),

	types.T_array_float32: onBytes(getDuplicatedRowIDABlkBytesFunc),
	types.T_array_float64: onBytes(getDuplicatedRowIDABlkBytesFunc),
}
var containsNABlkFunctions = map[types.T]dedupOpFactory{
	types.T_Rowid: onFixed(containsNABlkFuncFactory(types.CompareRowidRowidAligned)),
}

var containsAlkFunctions = map[types.T]dedupOpFactory{
	types.T_Rowid: onFixed(containsABlkFuncFactory(types.CompareRowidRowidAligned)),
}

// dedupOp probes the keys, or those in a non-empty sels, against a block.
type dedupOp func(keys *vector.Vector, sels *nulls.Nulls) error

// dedupOpFactory makes the dedupOp of one key type. A factory's args are those
// its parse function takes.
type dedupOpFactory func(args ...any) dedupOp

func onFixed[T any](probe func(args ...any) func(T, bool, int) error) dedupOpFactory {
	return func(args ...any) dedupOp {
		op := probe(args...)
		return func(keys *vector.Vector, sels *nulls.Nulls) error {
			return vector.ForeachFixed(keys, sels, op)
		}
	}
}

func onBytes(probe func(args ...any) func([]byte, bool, int) error) dedupOpFactory {
	return func(args ...any) dedupOp {
		op := probe(args...)
		return func(keys *vector.Vector, sels *nulls.Nulls) error {
			return vector.ForeachBytes(keys, sels, op)
		}
	}
}

// makeDedupOp makes the dedupOp of key type oid.
func makeDedupOp(oid types.T, factories map[types.T]dedupOpFactory, args ...any) (dedupOp, error) {
	factory, ok := factories[oid]
	if !ok {
		return nil, moerr.NewInternalErrorNoCtxf("dedup: unsupported key type %s", oid.String())
	}
	return factory(args...), nil
}

func parseNAGetDuplicatedArgs(args ...any) (vec *vector.Vector, rowIDs *vector.Vector, blkID types.Blockid) {
	vec = args[0].(*vector.Vector)
	if args[1] != nil {
		rowIDs = args[1].(*vector.Vector)
	}
	if args[2] != nil {
		blkID = args[2].(types.Blockid)
	}
	return
}

func parseNAContainsArgs(args ...any) (vec *vector.Vector, rowIDs *vector.Vector) {
	vec = args[0].(*vector.Vector)
	if args[1] != nil {
		rowIDs = args[1].(*vector.Vector)
	}
	return
}

// aBlkMatches decides what a row of an appendable block, whose key equals a
// probed one, means to the transaction.
type aBlkMatches struct {
	rowIDs   *vector.Vector
	blkID    types.Blockid
	loader   *commitTSLoader
	txn      txnif.TxnReader
	from, to types.TS
}

// visit sets rowIDs[rowOffset] to row of the block if the row is a duplicate.
func (m *aBlkMatches) visit(row, rowOffset int) error {
	tsVec, abortVec, err := m.loader.get()
	if err != nil {
		return err
	}
	if isAborted(abortVec, row) {
		return nil
	}
	// Legacy objects and TN rewrites containing CN-created rows may
	// not carry row commit timestamps. Incremental dedup is only a
	// fallback for lock/recheck paths, so it skips that unverifiable
	// row rather than reintroducing rewrite false positives during
	// upgrades. Strict policies stay conservative. This avoids
	// adding lineage or an upgrade protocol to every merge.
	if missingCommitTS(tsVec, row) {
		if m.txn.GetDedupType().SkipTargetOldCommitted() {
			return nil
		}
		return vector.UpdateFixedAt(m.rowIDs, rowOffset, objectio.NewRowid(&m.blkID, uint32(row)))
	}
	commitTS := vector.GetFixedAtNoTypeCheck[types.TS](tsVec, row)
	if commitTS.Equal(&txnif.UncommitTS) {
		return nil
	}
	// `from` is the first timestamp in the dedup window. Callers
	// advance their exclusive watermark with Next(), so equality
	// must remain visible here.
	if commitTS.LT(&m.from) {
		return nil
	}
	if commitTS.GT(&m.to) {
		return nil
	}
	startTS := m.txn.GetStartTS()
	if commitTS.GT(&startTS) {
		logutil.Info("Dedup-WW",
			zap.String("txn", m.txn.Repr()),
			zap.Int("row offset", row),
			zap.String("commit ts", commitTS.ToString()),
		)
		return txnif.ErrTxnWWConflict
	}
	return vector.UpdateFixedAt(m.rowIDs, rowOffset, objectio.NewRowid(&m.blkID, uint32(row)))
}

func parseAGetDuplicateRowIDsArgs(args ...any) (vec *vector.Vector, m *aBlkMatches) {
	m = &aBlkMatches{}
	vec = args[0].(*vector.Vector)
	if args[1] != nil {
		m.rowIDs = args[1].(*vector.Vector)
	}
	if args[2] != nil {
		m.blkID = args[2].(types.Blockid)
	}
	if args[3] != nil {
		m.loader = args[3].(*commitTSLoader)
	}
	if args[4] != nil {
		m.txn = args[4].(txnif.TxnReader)
	}
	if args[5] != nil {
		m.from = args[5].(types.TS)
	}
	if args[6] != nil {
		m.to = args[6].(types.TS)
	}
	return
}

// commitTSLoader keeps commit timestamps block-scoped. The primary-key
// zonemap and exact-key comparison run first, so the extra column is never
// loaded for blocks without an actual candidate. Both success and failure are
// cached to keep the storage read bounded to once per candidate block.
type commitTSLoader struct {
	load     func() (*vector.Vector, *vector.Vector, error)
	commitTS *vector.Vector
	abort    *vector.Vector
	err      error
	loaded   bool
}

func (loader *commitTSLoader) get() (*vector.Vector, *vector.Vector, error) {
	if !loader.loaded {
		loader.commitTS, loader.abort, loader.err = loader.load()
		loader.loaded = true
	}
	return loader.commitTS, loader.abort, loader.err
}

func isAborted(abort *vector.Vector, row int) bool {
	if abort == nil || abort.IsConstNull() || row >= abort.Length() {
		return false
	}
	return vector.GetFixedAtNoTypeCheck[bool](abort, row)
}

func (loader *commitTSLoader) close() {
	if loader.commitTS != nil {
		vector.ReleaseVector(loader.commitTS)
		loader.commitTS = nil
	}
	if loader.abort != nil {
		vector.ReleaseVector(loader.abort)
		loader.abort = nil
	}
}

func missingCommitTS(vec *vector.Vector, row int) bool {
	return vec == nil || row >= vec.Length() || vec.IsNull(uint64(row))
}

func parseAContainsArgs(args ...any) (
	vec *vector.Vector, rowIDs *vector.Vector,
	scanFn func(uint16) (commitTS, abort *vector.Vector, err error),
	txn txnif.TxnReader, delsFn func(rowID any, ts types.TS) (types.TS, error),
) {
	vec = args[0].(*vector.Vector)
	if args[1] != nil {
		rowIDs = args[1].(*vector.Vector)
	}
	if args[2] != nil {
		scanFn = args[2].(func(bid uint16) (commitTS, abort *vector.Vector, err error))
	}
	if args[3] != nil {
		txn = args[3].(txnif.TxnReader)
	}
	if args[4] != nil {
		delsFn = args[4].(func(rowID any, ts types.TS) (types.TS, error))
	}
	return
}

func getDuplicateRowIDNABlkFuncFactory[T any](comp func(T, T) int) func(args ...any) func(T, bool, int) error {
	return func(args ...any) func(T, bool, int) error {
		vec, rowIDs, blkID := parseNAGetDuplicatedArgs(args...)
		vs := vector.MustFixedColNoTypeCheck[T](vec)
		return func(v T, _ bool, row int) (err error) {
			// logutil.Infof("row=%d,v=%v", row, v)
			if !rowIDs.IsNull(uint64(row)) {
				return
			}
			if offset, existed := compute.GetOffsetWithFunc(
				vs,
				v,
				comp,
				nil,
			); existed {
				rowID := objectio.NewRowid(&blkID, uint32(offset))
				return vector.UpdateFixedAt(rowIDs, row, rowID)
			}
			return
		}
	}
}

func containsNABlkFuncFactory[T any](comp func(T, T) int) func(args ...any) func(T, bool, int) error {
	return func(args ...any) func(T, bool, int) error {
		vec, rowIDs := parseNAContainsArgs(args...)
		vs := vector.MustFixedColNoTypeCheck[T](vec)
		return func(v T, isNull bool, row int) (err error) {
			// logutil.Infof("row=%d,v=%v", row, v)
			if rowIDs.IsNull(uint64(row)) {
				return
			}
			if _, existed := compute.GetOffsetWithFunc(
				vs,
				v,
				comp,
				nil,
			); existed {
				return rowIDs.TrySetNull(uint64(row))
			}
			return
		}
	}
}

func getDuplicatedRowIDsNABlkBytesFunc(args ...any) func([]byte, bool, int) error {
	vec, rowIDs, blkID := parseNAGetDuplicatedArgs(args...)
	return func(v []byte, _ bool, row int) (err error) {
		// logutil.Infof("row=%d,v=%v", row, v)
		if !rowIDs.IsNull(uint64(row)) {
			return
		}
		if offset, existed := compute.GetOffsetOfBytes(
			vec,
			v,
			nil,
		); existed {
			rowID := objectio.NewRowid(&blkID, uint32(offset))
			return vector.UpdateFixedAt(rowIDs, row, rowID)
		}
		return
	}
}

func getDuplicatedRowIDNABlkOrderedFunc[T types.OrderedT](args ...any) func(T, bool, int) error {
	vec, rowIDs, blkID := parseNAGetDuplicatedArgs(args...)
	vs := vector.MustFixedColNoTypeCheck[T](vec)
	return func(v T, _ bool, row int) (err error) {
		// logutil.Infof("row=%d,v=%v", row, v)
		if !rowIDs.IsNull(uint64(row)) {
			return
		}
		if offset, existed := compute.GetOffsetOfOrdered(
			vs,
			v,
			nil,
		); existed {
			rowID := objectio.NewRowid(&blkID, uint32(offset))
			return vector.UpdateFixedAt(rowIDs, row, rowID)
		}
		return
	}
}

func getDuplicatedRowIDABlkBytesFunc(args ...any) func([]byte, bool, int) error {
	vec, matches := parseAGetDuplicateRowIDsArgs(args...)
	rowIDs := matches.rowIDs
	blockRows := vec.Length()
	data := vec
	// The immutable block is consumed sequentially. Index repeated probes with
	// bounded samples: hashing and retained memory must not grow with key width.
	// Full bytes are checked before MVCC is loaded, including bucket collisions.
	// Links retain reverse row order for duplicate versions.
	bucketKey := func(value []byte) [2]uint64 {
		n := min(len(value), 16)
		return [2]uint64{xxhash.Sum64(value[:n]), xxhash.Sum64(value[len(value)-n:]) ^ uint64(len(value))}
	}
	lookup := struct {
		probes int
		heads  map[[2]uint64]int
		next   []int
	}{}
	return func(v1 []byte, _ bool, rowOffset int) error {
		if !rowIDs.IsNull(uint64(rowOffset)) {
			return nil
		}
		if lookup.heads == nil && blockRows > 32 {
			lookup.probes++
			if lookup.probes > 32 {
				lookup.heads = make(map[[2]uint64]int, blockRows)
				lookup.next = make([]int, blockRows)
				for row := 0; row < blockRows; row++ {
					var value []byte
					if !vec.IsNull(uint64(row)) {
						value = data.GetBytesAt(row)
					}
					key := bucketKey(value)
					lookup.next[row] = lookup.heads[key]
					lookup.heads[key] = row + 1
				}
			}
		}
		if lookup.heads != nil {
			for pos := lookup.heads[bucketKey(v1)]; pos != 0; pos = lookup.next[pos-1] {
				var value []byte
				if !vec.IsNull(uint64(pos - 1)) {
					value = data.GetBytesAt(pos - 1)
				}
				if compute.CompareBytes(v1, value) != 0 {
					continue
				}
				if err := matches.visit(pos-1, rowOffset); err != nil {
					return err
				}
				if !rowIDs.IsNull(uint64(rowOffset)) {
					return nil
				}
			}
			return nil
		}
		for row := blockRows - 1; row >= 0; row-- {
			var value []byte
			if !vec.IsNull(uint64(row)) {
				value = data.GetBytesAt(row)
			}
			if compute.CompareBytes(v1, value) != 0 {
				continue
			}
			if err := matches.visit(row, rowOffset); err != nil {
				return err
			}
			if !rowIDs.IsNull(uint64(rowOffset)) {
				return nil
			}
		}
		return nil
	}
}

func getDuplicatedRowIDABlkFuncFactory[T types.FixedSizeT](comp func(T, T) int) func(args ...any) func(T, bool, int) error {
	return func(args ...any) func(T, bool, int) error {
		vec, matches := parseAGetDuplicateRowIDsArgs(args...)
		rowIDs := matches.rowIDs
		blockRows := vec.Length()
		var vals []T
		var constant T
		if !vec.IsConst() {
			vals = vector.MustFixedColWithTypeCheck[T](vec)
		} else if !vec.IsConstNull() {
			constant = vector.GetFixedAtNoTypeCheck[T](vec, 0)
		}
		return func(v1 T, _ bool, rowOffset int) error {
			if !rowIDs.IsNull(uint64(rowOffset)) {
				return nil
			}
			for row := blockRows - 1; row >= 0; row-- {
				v2 := constant
				if vals != nil {
					v2 = vals[row]
				}
				if comp(v1, v2) != 0 {
					continue
				}
				if err := matches.visit(row, rowOffset); err != nil {
					return err
				}
				if !rowIDs.IsNull(uint64(rowOffset)) {
					return nil
				}
			}
			return nil
		}
	}
}

func containsABlkFuncFactory[T types.FixedSizeT](comp func(T, T) int) func(args ...any) func(T, bool, int) error {
	return func(args ...any) func(T, bool, int) error {
		vec, rowIDs, scanFn, txn, delsFn := parseAContainsArgs(args...)
		vs := vector.MustFixedColNoTypeCheck[T](vec)
		return func(v1 T, _ bool, rowOffset int) error {
			if rowIDs.IsNull(uint64(rowOffset)) {
				return nil
			}
			var tsVec, abortVec *vector.Vector
			defer func() {
				if tsVec != nil {
					vector.ReleaseVector(tsVec)
					tsVec = nil
				}
				if abortVec != nil {
					vector.ReleaseVector(abortVec)
					abortVec = nil
				}
			}()
			if row, existed := compute.GetOffsetWithFunc(
				vs,
				v1,
				comp,
				nil,
			); existed {
				if tsVec == nil {
					var err error
					tsVec, abortVec, err = scanFn(0)
					if err != nil {
						return err
					}
				}
				first := row
				for first > 0 && comp(vs[first-1], v1) == 0 {
					first--
				}
				for row = first; row < len(vs) && comp(vs[row], v1) == 0; row++ {
					if isAborted(abortVec, row) {
						continue
					}
					commitTS := tsVec.GetValue(row).(types.TS)
					if commitTS.Equal(&txnif.UncommitTS) {
						continue
					}
					if err := rowIDs.TrySetNull(uint64(rowOffset)); err != nil {
						return err
					}
					startTS := txn.GetStartTS()
					if commitTS.GT(&startTS) {
						ts, err := delsFn(v1, commitTS)
						if err != nil {
							return err
						}
						if ts.GT(&startTS) {
							logutil.Info("Dedup-WW",
								zap.String("txn", txn.Repr()),
								zap.Int("row offset", row),
								zap.String("commit ts", commitTS.ToString()),
								zap.String("original commit ts", ts.ToString()),
							)
							return txnif.ErrTxnWWConflict
						}
					}
				}
			}
			return nil
		}
	}
}
