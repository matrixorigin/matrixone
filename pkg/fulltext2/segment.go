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

package fulltext2

import (
	"encoding/binary"
	"math"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
)

const (
	// MaxCappedTf caps stored term frequency at one byte (matches classic
	// fulltext's tf cap and bm25's MaxCappedTf) — long docs with a hugely
	// repeated term saturate rather than skewing the score.
	MaxCappedTf = 255

	// BlockSize is the doc count per block-max skip block (matches bm25's
	// BlockSize). One (lastDoc, maxTf, minDocLen) triple is derived per block at
	// load, letting WAND skip whole blocks whose score bound can't make top-k.
	BlockSize = 128
)

// termPostings is the in-memory posting list for one term, ordered by doc ord.
//
// It mirrors bm25's termPostings but carries POSITIONS (per doc, the token
// offsets of this term) — the positional payload phrase / NL adjacency and
// ngram reassembly need, which the position-free bm25 engine omits. The score
// upper-bound inputs (maxTf, minDocLen, block-max) are stored RAW and
// idf/avgdl-free so one segment serves both TF-IDF and BM25; the active scorer
// derives its max-impact bound at query time.
type termPostings struct {
	docIDs    []int64   // BUILD-side doc ords, ascending, len == df; nil on a LOADED segment
	tfs       []uint8   // BUILD-side parallel capped tf (<= MaxCappedTf); nil on a LOADED segment
	positions [][]int32 // BUILD-side per-doc positions (len == df); nil on a LOADED segment

	// ndoc is the document frequency (df). On a LOADED segment docIDs/tfs are NOT
	// expanded — they live block-compressed in blockData (a view into the mmap) —
	// so ndoc is the authoritative count. On a build-side segment it equals
	// len(docIDs) (set by deriveTermStats).
	ndoc int

	// LOADED-side docID/tf blocks: this term's postings kept COMPRESSED as
	// BlockSize-doc blocks (per block: docID gaps as delta+varint from the previous
	// block's last ord, then the block's raw tf bytes), a view into the segment's
	// mmap. docIDs are the largest resident section (~46% at load), needed in full
	// ONLY by phrase verification / MERGE / boolean — WAND ranking touches only the
	// blocks its block-max walk lands on. So they are NOT expanded at load; the WAND
	// cursor decodes one block on demand (fillBlock), and the cold paths materialize
	// transiently (materializeDocIDs/materializeTfs). blockOff[b] is block b's byte
	// offset within blockData (len nblk+1, cumulative). nil on a build-side segment.
	blockData []byte
	blockOff  []int64

	// LOADED-side positions (Deserialize): this term's positions kept COMPRESSED
	// (delta+varint, per doc: pc + position gaps), a view into the segment's
	// resident positions buffer. Positions are the largest section (~48%) and are
	// needed ONLY for phrase verification / MERGE — never for WAND ranking — so they
	// are NOT expanded into RAM at load; callers decode on demand via
	// materializePositions() (whole list) or the phrase cursor (one doc at a time).
	posRaw []byte
	// blockPosOff[b] is block b's byte offset within posRaw (len nblk+1, cumulative),
	// so a block's positions are seekable without decoding the prior blocks — the
	// position analogue of blockOff. nil when positions are stored flat.
	blockPosOff []int64

	// Term-level score-UB inputs (raw, scorer-agnostic).
	maxTf     uint8 // max tf over all postings
	minDocLen int32 // min doc length over all postings

	// Block-Max skip-block metadata, one entry per ceil(df/BlockSize). Computed at
	// BUILD (deriveTermStats) and STORED in the ranking directory, read back RESIDENT
	// at load (never re-derived from the compressed blocks). Raw / scorer-agnostic.
	blockLastDoc  []int64 // last (max) ord in each block
	blockMaxTf    []uint8 // max tf in each block
	blockMinDocLn []int32 // min doc length in each block
}

// df is the document frequency (number of docs containing the term).
func (p *termPostings) df() int {
	if p.docIDs != nil {
		return len(p.docIDs) // build-side (authoritative before ndoc is set)
	}
	return p.ndoc
}

// nblk is the number of Block-Max skip blocks (== ceil(df/BlockSize)).
func (p *termPostings) nblk() int { return len(p.blockLastDoc) }

// blockLen is the number of postings in block b (BlockSize, or the remainder for
// the last block).
func (p *termPostings) blockLen(b int) int {
	n := p.df() - b*BlockSize
	if n > BlockSize {
		n = BlockSize
	}
	return n
}

// fillBlock decodes block b's docIDs and tfs into outDocs/outTfs (each cap >=
// BlockSize) and returns the block length. Build-side copies the flat slices;
// loaded-side varint-decodes the block from blockData (the mmap view): docID gaps
// accumulate from the previous block's last ord (resident blockLastDoc[b-1]), then
// the raw tf bytes follow. The WAND cursor calls this once per block it lands on;
// materializeDocIDs/Tfs call it per block to rebuild the flat arrays.
func (p *termPostings) fillBlock(b int, outDocs []int64, outTfs []uint8) int {
	blen := p.blockLen(b)
	if p.docIDs != nil { // build-side: copy from the flat arrays
		lo := b * BlockSize
		copy(outDocs[:blen], p.docIDs[lo:lo+blen])
		copy(outTfs[:blen], p.tfs[lo:lo+blen])
		return blen
	}
	data := p.blockData[p.blockOff[b]:p.blockOff[b+1]]
	var prev int64
	if b > 0 {
		prev = p.blockLastDoc[b-1]
	}
	return fillBlockData(data, prev, blen, outDocs, outTfs)
}

// fillBlockData decodes one encoded block (blen docID gaps from prev, then the raw tf
// bytes) and returns the number of postings decoded.
func fillBlockData(data []byte, prev int64, blen int, outDocs []int64, outTfs []uint8) int {
	off := 0
	for i := 0; i < blen; i++ {
		// Guard corrupt/torn block bytes that survive the CRC: a malformed docID varint
		// (n<=0) or one that over-consumes would otherwise make the tf copy below slice
		// out of range and panic the query goroutine. Return the docs decoded so far —
		// the position decoder likewise stops at malformed varints.
		if off >= len(data) {
			return i
		}
		g, n := binary.Uvarint(data[off:])
		if n <= 0 {
			return i
		}
		off += n
		prev += int64(g)
		outDocs[i] = prev
	}
	// tfs are blen raw bytes after the docID gaps; on corruption they may not all be
	// present. Copy only what the block actually holds (never past len(data)).
	if off+blen > len(data) {
		blen = len(data) - off
	}
	copy(outTfs[:blen], data[off:off+blen])
	return blen
}

// fillBlockDocs decodes only block b's doc IDs. Phrase intersection never reads term
// frequency, so using fillBlockDocs there avoids a redundant tf copy for every block the
// doc cursor visits. WAND keeps using fillBlock because it scores with tf.
func (p *termPostings) fillBlockDocs(b int, outDocs []int64) int {
	blen := p.blockLen(b)
	if p.docIDs != nil {
		lo := b * BlockSize
		copy(outDocs[:blen], p.docIDs[lo:lo+blen])
		return blen
	}
	data := p.blockData[p.blockOff[b]:p.blockOff[b+1]]
	var prev int64
	if b > 0 {
		prev = p.blockLastDoc[b-1]
	}
	return decodeBlockDocs(data, prev, outDocs[:blen])
}

func decodeBlockDocs(data []byte, prev int64, out []int64) int {
	off := 0
	for i := range out {
		if off >= len(data) {
			return i
		}
		g, n := binary.Uvarint(data[off:])
		if n <= 0 {
			return i
		}
		off += n
		prev += int64(g)
		out[i] = prev
	}
	return len(out)
}

// docPositionCount consumes the count and bounds it by the available bytes.
// A malformed count consumes nothing, as in the original block decoder.
func docPositionCount(data []byte) (int, []byte) {
	pc, n := binary.Uvarint(data)
	if n <= 0 {
		return 0, data
	}
	data = data[n:]
	return int(min(pc, uint64(len(data)))), data
}

// singleByteDocPosition recognizes a single position with a one-byte gap.
// Keeping this check inline lets cursor loops handle the common case locally.
func singleByteDocPosition(data []byte) bool {
	return len(data) >= 2 && data[0] == 1 && data[1] < 0x80
}

func skipDocPositions(data []byte) []byte {
	pc, gaps := docPositionCount(data)
	return skipDocPositionGaps(pc, gaps)
}

func skipDocPositionGaps(pc int, data []byte) []byte {
	for i := 0; i < pc && len(data) != 0; i++ {
		if data[0] < 0x80 {
			data = data[1:]
		} else if len(data) > 1 && data[1] < 0x80 {
			data = data[2:]
		} else {
			_, n := binary.Uvarint(data)
			if n <= 0 {
				break // leave the malformed gap for the next slot, as in decoding
			}
			data = data[n:]
		}
	}
	return data
}

func decodeDocPositions(data []byte, pos []int32) ([]int32, []byte) {
	return decodeDocPositionsBounded(data, pos, math.MaxInt)
}

func decodeDocPositionsBounded(data []byte, pos []int32, maxTokens int) ([]int32, []byte) {
	pc, data := docPositionCount(data)
	if pc > maxTokens {
		// A term cannot occur more often than the segment's longest document
		// has tokens. Skip an impossible list without growing position scratch.
		return pos[:0], skipDocPositionGaps(pc, data)
	}
	if cap(pos) < pc {
		// Successive documents can have slightly larger position counts.
		// Grow geometrically without copying the previous document's data.
		pos = make([]int32, pc, max(pc, cap(pos)+cap(pos)/2))
	}
	return decodeDocPositionGaps(data, pos[:pc])
}

// decodeDocPositionGaps writes one document's gaps into caller-provided space.
func decodeDocPositionGaps(data []byte, pos []int32) ([]int32, []byte) {
	var pp int32
	i := 0
	for ; i < len(pos) && len(data) != 0; i++ {
		gap := int32(data[0])
		width := 1
		if gap >= 0x80 {
			if len(data) > 1 && data[1] < 0x80 {
				gap = gap&0x7f | int32(data[1])<<7
				width = 2
			} else {
				g, n := binary.Uvarint(data)
				if n <= 0 {
					break
				}
				gap, width = int32(g), n
			}
		}
		data = data[width:]
		pp += gap
		pos[i] = pp
	}
	return pos[:i], data
}

// materializeDocIDs returns this term's full ascending doc ords (df entries): the
// build-side flat slice as-is, or a transient decode of every loaded block. Cold
// paths (phrase / MERGE / boolean) that scan all postings call this ONCE; WAND
// ranking never does (it decodes only the blocks its walk lands on).
func (p *termPostings) materializeDocIDs() []int64 {
	if p.docIDs != nil {
		return p.docIDs
	}
	out := make([]int64, p.ndoc)
	var scratch [BlockSize]uint8
	for b := 0; b < p.nblk(); b++ {
		lo := b * BlockSize
		p.fillBlock(b, out[lo:], scratch[:])
	}
	return out
}

// materializeTfs returns this term's full capped tf bytes (df entries): the
// build-side flat slice as-is, or a transient decode of every loaded block.
func (p *termPostings) materializeTfs() []uint8 {
	if p.tfs != nil {
		return p.tfs
	}
	out := make([]uint8, p.ndoc)
	var scratch [BlockSize]int64
	for b := 0; b < p.nblk(); b++ {
		lo := b * BlockSize
		p.fillBlock(b, scratch[:], out[lo:])
	}
	return out
}

// materializeDocIDsChecked decodes all posting blocks and returns an error if any
// block is truncated or yields an out-of-range ordinal (used by MERGE/ReconstructLiveDocs).
func (p *termPostings) materializeDocIDsChecked(docLimit int64) ([]int64, error) {
	if p.docIDs != nil {
		return p.docIDs, nil
	}
	out := make([]int64, p.ndoc)
	var scratch [BlockSize]uint8
	for b := 0; b < p.nblk(); b++ {
		lo := b * BlockSize
		want := p.blockLen(b)
		got := p.fillBlock(b, out[lo:], scratch[:])
		if got != want {
			return nil, moerr.NewInternalErrorNoCtxf("fulltext2: truncated posting block %d (decoded %d/%d docs)", b, got, want)
		}
		if docLimit > 0 && got > 0 && (out[lo] < 0 || out[lo+got-1] >= docLimit) {
			return nil, moerr.NewInternalErrorNoCtxf("fulltext2: posting block %d ordinal out of range [0,%d)", b, docLimit)
		}
	}
	return out, nil
}

// materializeTfsChecked decodes all tf bytes and returns an error if any block is truncated.
func (p *termPostings) materializeTfsChecked() ([]uint8, error) {
	if p.tfs != nil {
		return p.tfs, nil
	}
	out := make([]uint8, p.ndoc)
	var scratch [BlockSize]int64
	for b := 0; b < p.nblk(); b++ {
		lo := b * BlockSize
		want := p.blockLen(b)
		got := p.fillBlock(b, scratch[:], out[lo:])
		if got != want {
			return nil, moerr.NewInternalErrorNoCtxf("fulltext2: truncated posting block %d tf bytes (decoded %d/%d docs)", b, got, want)
		}
	}
	return out, nil
}

// materializePositionsChecked decodes per-doc token positions and returns an error on
// truncated or malformed varints instead of silently dropping remaining positions.
func (p *termPostings) materializePositionsChecked() ([][]int32, error) {
	if p.positions != nil {
		return p.positions, nil
	}
	df := p.df()
	out := make([][]int32, df)
	off := 0
	for i := 0; i < df; i++ {
		if off >= len(p.posRaw) {
			return nil, moerr.NewInternalErrorNoCtxf("fulltext2: truncated positions at doc %d/%d", i, df)
		}
		pc, n := binary.Uvarint(p.posRaw[off:])
		if n <= 0 {
			return nil, moerr.NewInternalErrorNoCtxf("fulltext2: corrupt position count varint at doc %d", i)
		}
		off += n
		if pc > uint64(len(p.posRaw)-off) {
			return nil, moerr.NewInternalErrorNoCtxf("fulltext2: position count %d exceeds remaining bytes %d", pc, len(p.posRaw)-off)
		}
		doc := make([]int32, pc)
		var pp int32
		for m := uint64(0); m < pc; m++ {
			g, k := binary.Uvarint(p.posRaw[off:])
			if k <= 0 {
				return nil, moerr.NewInternalErrorNoCtxf("fulltext2: corrupt position gap varint at doc %d pos %d", i, m)
			}
			off += k
			pp += int32(g)
			doc[m] = pp
		}
		out[i] = doc
	}
	return out, nil
}

// materializePositions decodes this term's per-doc token positions (df entries):
// the build-side stored [][]int32 as-is, or the loaded-side compressed posRaw
// (delta+varint) transiently. Positions are NOT resident on a loaded segment, so a
// caller that needs them (phrase verification, MERGE) materializes ONCE per query
// and discards — WAND ranking never calls this. Panics on a build-side... no: a
// build-side segment returns tp.positions directly.
func (p *termPostings) materializePositions() [][]int32 {
	if p.positions != nil {
		return p.positions
	}
	df := p.df()
	out := make([][]int32, df)
	off := 0
	for i := 0; i < df; i++ {
		if off >= len(p.posRaw) {
			break // truncated/corrupt (defense-in-depth on already-checksummed data)
		}
		pc, n := binary.Uvarint(p.posRaw[off:])
		if n <= 0 {
			break
		}
		off += n
		// A doc's position count cannot exceed the remaining bytes (each gap is >= 1
		// varint byte), so a garbage pc can't make() an unbounded slice.
		if pc > uint64(len(p.posRaw)-off) {
			pc = uint64(len(p.posRaw) - off)
		}
		doc := make([]int32, pc)
		var pp int32
		for m := uint64(0); m < pc; m++ {
			g, k := binary.Uvarint(p.posRaw[off:])
			if k <= 0 {
				break
			}
			off += k
			pp += int32(g)
			doc[m] = pp
		}
		out[i] = doc
	}
	return out
}

// Segment is one loadable in-memory fulltext v2 index unit — a tag=0 base sub or
// a tag=1 CDC tail frame (§4 of fulltext2.md). It is the positional analogue of
// bm25's WandModel: same docmap (ord → pk, docLen) and avgDocLen, but its term
// dict is keyed by the actual indexed term STRING and kept sorted so one
// structure serves both O(log n) lookup and prefix enumeration (`word*`).
type Segment struct {
	trace     *queryTrace // set only on a query-local view
	Id        string
	N         int64   // number of documents (= len(pks))
	PkType    int32   // types.T of the source primary key (output decode + membership)
	AvgDocLen float64 // average doc length; set at LOAD across all loaded segments

	// Recency orders segments for liveness when the same pk lands in several
	// (UPDATE / reinsert / a stale base copy) — only the highest-Recency copy is
	// live. Same semantics as bm25's WandModel.Recency (chunk_id for a tag=1
	// tail delta, metadata.recency for a tag=0 base).
	Recency int64
	// Only a persisted base can lose a recency tie to a CDC update or
	// delete. An equal-recency reinsertion in the tail stays live.
	isStoredBase bool

	// pks is the BUILD-side ord->pk slice (set while building an in-memory segment).
	// On a LOADED segment it is nil: instead of materializing N boxed `any` pks (~24 B
	// each — the O(docs) resident floor after the liveLoc removal), decodeDocmap keeps
	// pkOffsets (4 B/doc, the byte offset of each pk in the docmap bytes) + pkRaw (a
	// VIEW into those bytes, mmap-backed for a base), and pk(ord) decodes on demand.
	pks       []any
	pkOffsets []int32 // loaded-side: ord -> offset of pk's length prefix in pkRaw
	pkRaw     []byte  // loaded-side: the docmap bytes (view; pks live here len-prefixed)
	docLen    []int32 // ord -> document length (token count), for BM25
	maxDocLen int32   // derived at build/load, never serialized

	// INCLUDE columns: actual per-doc scalar values stored in the docmap (ord-aligned),
	// used for in-index prefiltering and covering projection so a covered query needs no
	// JOIN back to the base table. Encoded with the same pk codec (fixed-width dense for
	// numerics, [u32 len][content] for varchar/char). All slices are nil when the index has
	// no INCLUDE columns.
	//
	// Build-side: includeVals[ord] is the row's per-column values ([]any of len(includeTypes));
	// a nil element is SQL NULL. Loaded-side: includeVals is nil, and
	// includeOffsets[ord*nIncl+col] is the byte offset (into includeRaw, a view over the
	// docmap bytes == pkRaw) of column col's [nullFlag][u32 len][content] entry, decoded on
	// demand by includeVal(ord, col).
	// The docmap include section splits columns into a dense stride-addressed FIXED region
	// (the integer family — no per-doc offset needed, computed by stride) and an
	// offset-addressed VARLENA region (varchar/char). So a numeric-only INCLUDE index keeps
	// ZERO resident offset entries; only varlena columns cost a resident offset table.
	includeTypes []int32       // types.T of each INCLUDE column (len = nIncl, col order)
	includeVals  [][]any       // build-side: ord -> per-column values (nil element = NULL)
	includeRaw   []byte        // loaded-side: docmap bytes view (== pkRaw), mmap-backed on a base
	includeLay   includeLayout // loaded-side: derived per-column fixed/varlena addressing
	// loaded-side: byte offset of the FIXED region within includeRaw; the VARLENA offset table
	// (ord*nVarlena+varlenaIdx -> offset). includeVarOffsets is nil when all columns are fixed.
	includeFixedStart int
	includeVarOffsets []int32

	// term dict, BUILD-side representation — dictionary-free, keyed by the
	// indexed term string. `terms` accumulates postings during build and gives
	// O(1) exact lookup; `sortedTerms` is the ascending key list. On serialize
	// these feed buildTermDictFST (termdict.go), whose vellum FST is the compact
	// on-disk / loaded form used for query lookup + prefix. Kept consistent:
	// every key in `terms` appears once in `sortedTerms`.
	terms       map[string]*termPostings
	sortedTerms []string

	// term dict, LOADED-side representation — set by Deserialize, nil on a
	// build-side segment. `dict` is the vellum FST mapping term → the BYTE OFFSET of
	// that term's self-contained directory entry in `ranking`. A loaded segment does
	// not traverse posting directories at load: LookupLoaded decodes the touched
	// term's directory on demand, while clean-segment DF reads only its header.
	// Block/position data remains in `blocks`/`positions`, so resident directory heap
	// is O(the current query), not O(vocabulary). These slices are views into the
	// mmap/blob (kept alive by mmapData or GC). The build-side `terms` map is left nil.
	dict                       *termDict
	ranking, blocks, positions []byte

	// mmapData is the shared read-only mmap of a base segment's index file: the
	// FST, the compressed docID/tf blocks, and the compressed positions section are
	// all views into it (page-cache-backed, reclaimable, shared by all concurrent
	// queries — no copy, no off-heap). It is released by Free() under the cache's
	// eviction write-lock (no reader in flight). nil on a build-side or in-memory
	// (tail) segment, whose bytes are GC-managed Go slices.
	mmapData []byte
	// heapBytes is the size of the in-memory archive a Deserialized segment views
	// (a CDC tail); 0 for an mmap'd base or a build-side segment.
	heapBytes int64
	// release drops the hold that keeps the index file mmapData maps in the index-file cache.
	release func()
}

// maxDocLenOrScan also supports segments constructed directly in tests.
// Never populate the field here: query workers share immutable segments.
func (s *Segment) maxDocLenOrScan() int32 {
	if s.maxDocLen != 0 {
		return s.maxDocLen
	}
	var longest int32
	for _, n := range s.docLen {
		longest = max(longest, n)
	}
	return longest
}

// numDocs is the segment's document count, valid for both a build-side segment (== len(pks))
// and a loaded segment (== N, where pks is nil and pk(ord) decodes from pkRaw).
func (s *Segment) numDocs() int { return int(s.N) }

// pk returns the original pk value at ord. Build-side segments read the resident pks
// slice; loaded segments decode on demand from pkRaw at pkOffsets[ord] (a length-prefixed
// pk), so no O(docs) []any is held resident. pkType is validated once at decodeDocmap, so
// decodePk cannot fail here for a well-formed segment.
func (s *Segment) pk(ord int64) any {
	if s.pks != nil {
		return s.pks[ord]
	}
	off := int(s.pkOffsets[ord])
	l := int(binary.LittleEndian.Uint32(s.pkRaw[off:]))
	v, _ := decodePk(s.PkType, s.pkRaw[off+4:off+4+l])
	return v
}

// residentBytes is the Go heap a loaded segment keeps per document (document
// lengths, pk offsets, variable-width INCLUDE offsets) plus an in-memory archive
// it views. A base's mapping is charged separately.
func (s *Segment) residentBytes() int64 {
	return 4*int64(len(s.docLen)+len(s.pkOffsets)+len(s.includeVarOffsets)) + s.heapBytes
}

// pkKey is the pk's canonical encoded bytes as a map key, or false when its stored
// bytes cannot be read. On a loaded segment it views the docmap without copying and
// is valid while the segment is. A uuid is compared by value: it is parsed and
// re-encoded, so equal uuids give equal keys.
func (s *Segment) pkKey(ord int64) (string, bool) {
	var b []byte
	var err error
	switch {
	case s.PkType == int32(types.T_uuid):
		v := s.pk(ord)
		if v == nil {
			return "", false
		}
		b, err = encodePk(s.PkType, canonicalPk(s.PkType, v))
	case s.pks != nil:
		b, err = encodePk(s.PkType, s.pks[ord])
	default:
		b, err = s.pkContent(ord)
	}
	if err != nil {
		return "", false
	}
	return util.UnsafeBytesToString(b), true
}

// pkContent returns the canonical PK content bytes for a loaded segment without
// decoding them into a boxed Go value. The returned slice is a view into the
// immutable docmap/mmap and remains valid for the segment lifetime. Build-side
// segments do not have this encoded view and return an error.
func (s *Segment) pkContent(ord int64) (content []byte, err error) {
	if s.pks != nil {
		return nil, moerr.NewInternalErrorNoCtx("fulltext2: pk content requires a loaded segment")
	}
	if ord < 0 || ord >= s.N || ord >= int64(len(s.pkOffsets)) {
		return nil, moerr.NewInternalErrorNoCtxf("fulltext2: pk content ordinal out of range (ord=%d)", ord)
	}
	off := int(s.pkOffsets[ord])
	if off < 0 || len(s.pkRaw) < 4 || off > len(s.pkRaw)-4 {
		return nil, moerr.NewInternalErrorNoCtxf("fulltext2: pk content header out of range (ord=%d)", ord)
	}
	start := off + 4
	l := int(binary.LittleEndian.Uint32(s.pkRaw[off:start]))
	if l < 0 || l > len(s.pkRaw)-start {
		return nil, moerr.NewInternalErrorNoCtxf("fulltext2: pk content value out of range (ord=%d)", ord)
	}
	return s.pkRaw[start : start+l], nil
}

// includeLayout is the derived per-column addressing for the docmap include section: a dense
// stride-addressed FIXED region (the integer family) plus an offset-addressed VARLENA region
// (varchar/char). Fixed columns need NO per-doc offset — their value sits at a computed
// (ord*fixedStride + maskBytes + fixedValOff[col]) position — so only varlena columns cost a
// resident offset table. Derived once from the column types (build encode + load decode).
type includeLayout struct {
	fixedIdx    []int // per col: index among fixed cols (0..nFixed-1), or -1 if varlena
	varlenaIdx  []int // per col: index among varlena cols (0..nVarlena-1), or -1 if fixed
	fixedValOff []int // per col: byte offset of its value within a row's fixed value region (fixed cols)
	fixedWidth  []int // per col: byte width (fixed cols)
	nFixed      int
	nVarlena    int
	maskBytes   int // ceil(nFixed/8): the per-row NULL bitmask for fixed cols
	fixedStride int // maskBytes + sum(fixedWidth): bytes per doc in the fixed region
}

// computeIncludeLayout derives the fixed/varlena addressing from the INCLUDE column types.
func computeIncludeLayout(types []int32) includeLayout {
	l := includeLayout{
		fixedIdx:    make([]int, len(types)),
		varlenaIdx:  make([]int, len(types)),
		fixedValOff: make([]int, len(types)),
		fixedWidth:  make([]int, len(types)),
	}
	valOff := 0
	for c, t := range types {
		l.fixedIdx[c], l.varlenaIdx[c] = -1, -1
		if w, ok := fixedPkByteWidth(t); ok {
			l.fixedIdx[c] = l.nFixed
			l.fixedWidth[c] = w
			l.fixedValOff[c] = valOff
			valOff += w
			l.nFixed++
		} else {
			l.varlenaIdx[c] = l.nVarlena
			l.nVarlena++
		}
	}
	l.maskBytes = (l.nFixed + 7) / 8
	l.fixedStride = l.maskBytes + valOff
	return l
}

// nIncludeCols is the number of INCLUDE columns carried by this segment (0 = none).
func (s *Segment) nIncludeCols() int { return len(s.includeTypes) }

// decodeInclude returns the doc's INCLUDE column values (all columns, in index order; a nil
// element = SQL NULL), or nil when the segment has no INCLUDE columns. Carried out with a
// search Result so a covering query needs no base-table JOIN.
func (s *Segment) decodeInclude(ord int64) []any {
	n := len(s.includeTypes)
	if n == 0 {
		return nil
	}
	out := make([]any, n)
	for c := 0; c < n; c++ {
		if v, isNull, err := s.includeVal(ord, c); err == nil && !isNull {
			out[c] = v
		}
	}
	return out
}

// includeRawAt locates INCLUDE column col at ord in a LOADED segment (includeVals == nil)
// and returns the raw value bytes — for a FIXED column the width bytes, for a VARLENA
// column the content WITHOUT its [nullFlag][u32 len] prefix — whether the value is SQL NULL,
// and an error. It is the single decode primitive shared by includeVal (which then decodePk's
// the bytes) and appendIncludeTo (which copies them box-free).
//
// Belt-and-suspenders bounds (F3): every computed offset into includeRaw / includeVarOffsets
// is validated against the slice length, and a malformed/out-of-range segment returns an
// error rather than panicking on an out-of-range slice. Callers must pass col in [0,nIncl);
// includeRawAt still re-checks it defensively. The returned byte slice aliases includeRaw
// (mmap-backed on a loaded base segment) — the caller must copy before the segment is freed.
func (s *Segment) includeRawAt(ord int64, col int) (content []byte, isNull bool, err error) {
	if col < 0 || col >= len(s.includeTypes) || ord < 0 {
		return nil, false, moerr.NewInternalErrorNoCtxf("fulltext2: include access out of range (ord=%d col=%d)", ord, col)
	}
	lay := &s.includeLay
	n := len(s.includeRaw)
	if fi := lay.fixedIdx[col]; fi >= 0 {
		// FIXED region: value at a stride-computed position, NULL via the per-row bitmask.
		rowBase := s.includeFixedStart + int(ord)*lay.fixedStride
		if rowBase < 0 || rowBase+lay.fixedStride > n {
			return nil, false, moerr.NewInternalErrorNoCtxf("fulltext2: include fixed row out of range (ord=%d col=%d)", ord, col)
		}
		if s.includeRaw[rowBase+fi/8]&(1<<(uint(fi)&7)) != 0 {
			return nil, true, nil
		}
		valOff := rowBase + lay.maskBytes + lay.fixedValOff[col]
		w := lay.fixedWidth[col]
		if valOff < 0 || valOff+w > n { // within rowBase+fixedStride, but re-check the exact span
			return nil, false, moerr.NewInternalErrorNoCtxf("fulltext2: include fixed value out of range (ord=%d col=%d)", ord, col)
		}
		return s.includeRaw[valOff : valOff+w], false, nil
	}
	// VARLENA region: offset-addressed [nullFlag][u32 len][content].
	oi := int(ord)*lay.nVarlena + lay.varlenaIdx[col]
	if oi < 0 || oi >= len(s.includeVarOffsets) {
		return nil, false, moerr.NewInternalErrorNoCtxf("fulltext2: include varlena offset out of range (ord=%d col=%d)", ord, col)
	}
	off := int(s.includeVarOffsets[oi])
	if off < 0 || off >= n {
		return nil, false, moerr.NewInternalErrorNoCtxf("fulltext2: include varlena entry out of range (ord=%d col=%d)", ord, col)
	}
	if s.includeRaw[off] == includeNull {
		return nil, true, nil
	}
	if off+5 > n { // [nullFlag(1)][u32 len(4)]
		return nil, false, moerr.NewInternalErrorNoCtxf("fulltext2: include varlena header out of range (ord=%d col=%d)", ord, col)
	}
	l := int(binary.LittleEndian.Uint32(s.includeRaw[off+1:]))
	if l < 0 || off+5+l > n {
		return nil, false, moerr.NewInternalErrorNoCtxf("fulltext2: include varlena content out of range (ord=%d col=%d)", ord, col)
	}
	return s.includeRaw[off+5 : off+5+l], false, nil
}

// includeVal returns the value of INCLUDE column col at ord and whether it is SQL NULL.
// Build-side reads the resident includeVals; a loaded segment decodes on demand via
// includeRawAt (bounds-checked) + decodePk. Returns (nil, true, nil) when the segment has
// no INCLUDE columns.
func (s *Segment) includeVal(ord int64, col int) (any, bool, error) {
	nIncl := len(s.includeTypes)
	if nIncl == 0 || col < 0 || col >= nIncl {
		return nil, true, nil
	}
	if s.includeVals != nil { // build-side
		var v any
		if int(ord) < len(s.includeVals) && col < len(s.includeVals[ord]) {
			v = s.includeVals[ord][col]
		}
		return v, v == nil, nil
	}
	content, isNull, err := s.includeRawAt(ord, col)
	if err != nil || isNull {
		return nil, isNull, err
	}
	v, err := decodePk(s.includeTypes[col], content)
	if err != nil {
		return nil, false, err
	}
	return v, false, nil
}

// appendIncludeTo decodes INCLUDE column col at ord straight into k in the box-free
// ColumnBuffer form (the mirror of appendPkTo, extended for NULLs): a fixed-width column
// contributes its width bytes, a varlena column a [u32 len][content] entry, and a NULL is
// recorded in k.Nulls with a well-formed placeholder (width zero-bytes / [u32 0]) so the
// Data cursor stays aligned for AppendColumnBuffer. k.Type MUST be col's type. Returns an
// error only on a malformed/out-of-range segment (includeRawAt bounds); the caller stops
// the stream so a torn batch is never emitted.
func (s *Segment) appendIncludeTo(k *vectorindex.ColumnBuffer, col int, ord int64) error {
	fixedW, fixed := fixedPkByteWidth(int32(k.Type))
	if s.includeVals != nil { // build-side: re-encode the already-boxed value (no NEW box)
		var v any
		if int(ord) < len(s.includeVals) && col >= 0 && col < len(s.includeVals[ord]) {
			v = s.includeVals[ord][col]
		}
		if v == nil {
			cbAppendNull(k, fixedW, fixed)
			return nil
		}
		content, err := encodePk(int32(k.Type), v)
		if err != nil {
			return err
		}
		cbAppendVal(k, content, fixedW, fixed)
		return nil
	}
	content, isNull, err := s.includeRawAt(ord, col)
	if err != nil {
		return err
	}
	if isNull {
		cbAppendNull(k, fixedW, fixed)
		return nil
	}
	cbAppendVal(k, content, fixedW, fixed)
	return nil
}

// cbAppendVal appends a non-NULL value's bytes to a nullable ColumnBuffer: fixed types the
// content verbatim (exactly fixedW bytes), varlena types a [u32 len][content] entry. It
// keeps k.Nulls parallel to k.N once Nulls has been materialized (a prior NULL).
func cbAppendVal(k *vectorindex.ColumnBuffer, content []byte, fixedW int, fixed bool) {
	if fixed {
		k.Data = append(k.Data, content...) // exactly fixedW bytes
	} else {
		var lp [4]byte
		binary.LittleEndian.PutUint32(lp[:], uint32(len(content)))
		k.Data = append(k.Data, lp[:]...)
		k.Data = append(k.Data, content...)
	}
	if k.Nulls != nil {
		k.Nulls = append(k.Nulls, false)
	}
	k.N++
}

// appendAnyInclude appends a boxed INCLUDE value (or nil ⇒ SQL NULL) to a nullable
// ColumnBuffer, re-encoding via encodePk — the boxed-source analogue of appendIncludeTo,
// used by the LIMIT path whose top-k already materialized boxed Result.Include values.
// k.Type MUST be the column's type. An encode failure is RETURNED (not silently coerced to
// NULL): the value should be encodable (INCLUDE types are validated at CREATE), so a failure
// means real corruption — surface it, matching the streaming path (appendIncludeTo) which
// stops the stream on the same error rather than projecting a wrong NULL.
func appendAnyInclude(k *vectorindex.ColumnBuffer, v any) error {
	fixedW, fixed := fixedPkByteWidth(int32(k.Type))
	if v == nil {
		cbAppendNull(k, fixedW, fixed)
		return nil
	}
	content, err := encodePk(int32(k.Type), v)
	if err != nil {
		return err
	}
	cbAppendVal(k, content, fixedW, fixed)
	return nil
}

// cbAppendNull appends a SQL-NULL element: a well-formed placeholder in Data (width
// zero-bytes / a [u32 0] entry) so the Data cursor stays aligned, plus a true flag in
// k.Nulls (lazily materialized, backfilling the prior all-non-null elements).
func cbAppendNull(k *vectorindex.ColumnBuffer, fixedW int, fixed bool) {
	if k.Nulls == nil {
		k.Nulls = make([]bool, k.N, k.N+1) // backfill prior non-nulls as false
	}
	if fixed {
		k.Data = append(k.Data, make([]byte, fixedW)...)
	} else {
		var lp [4]byte // [u32 0]: zero-length content
		k.Data = append(k.Data, lp[:]...)
	}
	k.Nulls = append(k.Nulls, true)
	k.N++
}

// Free releases a loaded segment's mmap (and its backing file, if linked). Safe on
// a build-side / in-memory tail segment (nil mmapData → no-op) and idempotent. After
// Free the segment must not be queried; the VectorIndexCache holds the write lock
// when calling Destroy, and single-shot loaders (compact) Free after they finish
// reading. The loaded posting blocks (blockData) are views into mmapData, so
// munmap reclaims them — there is no off-heap buffer to deallocate.
func (s *Segment) Free() {
	if s.mmapData != nil {
		_ = munmap(s.mmapData)
		s.mmapData = nil
	}
	if s.release != nil {
		s.release()
		s.release = nil
	}
	s.ranking, s.blocks, s.positions = nil, nil, nil
}

// freeSegs frees every segment's off-heap buffers (nil-safe on build-side segs).
func freeSegs(segs []*Segment) {
	for _, s := range segs {
		if s != nil {
			s.Free()
		}
	}
}

// NewSegment returns an empty segment with the given id and pk type. Postings
// are added by the builder (a later slice); this is the shared zero value used
// by both the build sink and the loader.
func NewSegment(id string, pkType int32) *Segment {
	return &Segment{
		Id:     id,
		PkType: pkType,
		terms:  make(map[string]*termPostings),
	}
}

// NumDocs returns the document count in this segment.
func (s *Segment) NumDocs() int64 { return s.N }

// NumTerms returns the number of distinct terms in this segment.
func (s *Segment) NumTerms() int { return len(s.sortedTerms) }

// Lookup returns the posting list for an exact term, or (nil, false) if the term
// is not in this segment. O(1).
func (s *Segment) Lookup(term string) (*termPostings, bool) {
	p, ok := s.terms[term]
	return p, ok
}

// forEachPosting calls fn for every (term, posting-list) in the segment, whether
// build-side (terms map) or loaded-side (FST dict + loaded slices). Used by MERGE
// compaction to reconstruct each doc's terms from the positional postings.
func (s *Segment) forEachPosting(fn func(term string, tp *termPostings)) error {
	if s.dict == nil {
		for term, tp := range s.terms {
			fn(term, tp)
		}
		return nil
	}
	// Stream the FST (every term, ascending) instead of materializing the whole
	// vocabulary as a []string — MERGE reconstruction over a large index must not add an
	// O(vocabulary) string spike on top of the reconstruction buckets.
	return s.dict.forEachTerm(func(term string) error {
		if tp, ok := s.LookupLoaded(term); ok {
			fn(term, tp)
		}
		return nil
	})
}

// PrefixRange returns the sorted terms of this segment that start with prefix,
// in ascending order — the enumeration the `word*` boolean operator expands into
// a disjunctive slot. An empty prefix returns all terms. O(log n) to locate the
// range start, then linear in the number of matches.
//
// It relies solely on the sorted key list, so it works uniformly for gojieba
// words and ngram bigrams (both live in the same dictionary-free term dict).
func (s *Segment) PrefixRange(prefix string) []string {
	if prefix == "" {
		return s.sortedTerms
	}
	// First index whose term >= prefix.
	lo := sort.SearchStrings(s.sortedTerms, prefix)
	hi := lo
	for hi < len(s.sortedTerms) && hasPrefix(s.sortedTerms[hi], prefix) {
		hi++
	}
	return s.sortedTerms[lo:hi]
}

// TermRange returns this segment's terms in [lo, hi], both ends INCLUSIVE, in
// ascending order. The tuple term encoding is byte-order preserving, so a
// lexicographic term range IS a value range — which is what turns
// `json_extract_float64(j,'$.a.b') > 3.14` into a scan of this slice.
//
// Both ends inclusive matches the probe contract: a strict > or < simply
// includes the boundary term, and the caller's retained predicate removes those
// rows. Nothing here needs to know which comparison produced the bounds.
func (s *Segment) TermRange(lo, hi string) []string {
	if lo > hi {
		return nil
	}
	i := sort.SearchStrings(s.sortedTerms, lo)
	// first index whose term > hi
	j := sort.SearchStrings(s.sortedTerms, hi)
	for j < len(s.sortedTerms) && s.sortedTerms[j] == hi {
		j++
	}
	if i >= j {
		return nil
	}
	return s.sortedTerms[i:j]
}

// hasPrefix reports whether s begins with prefix. (Local rather than
// strings.HasPrefix to keep the hot prefix-scan allocation-free and explicit.)
func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}

// setTerms installs the term dict from a built/loaded map and (re)derives the
// sorted key list. Used by the builder and the loader; kept here so the
// terms/sortedTerms consistency invariant lives in one place.
func (s *Segment) setTerms(terms map[string]*termPostings) {
	s.terms = terms
	s.sortedTerms = make([]string, 0, len(terms))
	for t := range terms {
		s.sortedTerms = append(s.sortedTerms, t)
	}
	sort.Strings(s.sortedTerms)
}
