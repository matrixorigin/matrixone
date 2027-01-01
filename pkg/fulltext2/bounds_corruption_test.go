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
	"archive/tar"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"iter"
	"runtime"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/monlp/tokenizer"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/stretchr/testify/require"
)

func buildCorruptTarSegment(t *testing.T, docmap, fst, ranking, blocks, positions []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, m := range []struct {
		name string
		data []byte
	}{
		{memberDocmap, docmap},
		{memberTermDict, fst},
		{memberPostings, ranking},
		{memberBlocks, blocks},
		{memberPositions, positions},
	} {
		require.NoError(t, writeMember(tw, m.name, m.data))
	}
	require.NoError(t, tw.Close())
	return buf.Bytes()
}

func TestDecodeDocmapRejectsHugeDocCountWithoutLargeAlloc(t *testing.T) {
	// Construct a tiny (<1 KiB) tar segment whose docmap declares N = 1<<40.
	// Without pre-allocation bounds, make([]int32, n) would fatally abort with OOM.
	var docmap bytes.Buffer
	var hdr [12]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(types.T_int64))
	binary.LittleEndian.PutUint64(hdr[4:12], uint64(1<<40))
	docmap.Write(hdr[:])
	docmap.Write(make([]byte, 128))

	blob := buildCorruptTarSegment(t, docmap.Bytes(), nil, nil, nil, nil)
	require.LessOrEqual(t, len(blob), 4096)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	_, err := Deserialize("corrupt-docmap", bytes.NewReader(blob))
	runtime.ReadMemStats(&after)
	require.Error(t, err)
	require.ErrorContains(t, err, "exceeds payload size")
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(4<<20), "corrupt docmap must fail before allocating")
}

func TestDecodeDocmapIncludeSectionBounds(t *testing.T) {
	// Valid 2-doc docmap header + trailing truncated INCLUDE section claiming huge varlena/fixed.
	seg, err := BuildSegmentFromDocs("base", int32(types.T_int64), []Doc{
		{Pk: int64(1), Text: []byte("alpha")},
		{Pk: int64(2), Text: []byte("beta")},
	}, tokenizer.NewSimpleTokenizer())
	require.NoError(t, err)
	plainDocmap, err := seg.encodeDocmap()
	require.NoError(t, err)

	t.Run("truncated fixed include region", func(t *testing.T) {
		var dm bytes.Buffer
		dm.Write(plainDocmap)
		dm.WriteByte(docmapIncludeTag)
		var b4 [4]byte
		binary.LittleEndian.PutUint32(b4[:], 1)
		dm.Write(b4[:])
		binary.LittleEndian.PutUint32(b4[:], uint32(types.T_int64))
		dm.Write(b4[:])
		// Needs 2*(1+8)=18 bytes; provide only 2.
		dm.Write([]byte{0, 0})

		s := &Segment{}
		require.ErrorContains(t, s.decodeDocmap(dm.Bytes()), "truncated include fixed region")
	})

	t.Run("truncated varlena include region", func(t *testing.T) {
		var dm bytes.Buffer
		dm.Write(plainDocmap)
		dm.WriteByte(docmapIncludeTag)
		var b4 [4]byte
		binary.LittleEndian.PutUint32(b4[:], 1)
		dm.Write(b4[:])
		binary.LittleEndian.PutUint32(b4[:], uint32(types.T_varchar))
		dm.Write(b4[:])
		// Needs at least 2 null-flag bytes for N=2; provide only 1.
		dm.WriteByte(includeNull)

		s := &Segment{}
		require.ErrorContains(t, s.decodeDocmap(dm.Bytes()), "truncated include varlena")
	})

	t.Run("varlena value length wraps or exceeds payload", func(t *testing.T) {
		var dm bytes.Buffer
		dm.Write(plainDocmap)
		dm.WriteByte(docmapIncludeTag)
		var b4 [4]byte
		binary.LittleEndian.PutUint32(b4[:], 1)
		dm.Write(b4[:])
		binary.LittleEndian.PutUint32(b4[:], uint32(types.T_varchar))
		dm.Write(b4[:])
		dm.WriteByte(includeNotNull)
		binary.LittleEndian.PutUint32(b4[:], 0xFFFFFFFF)
		dm.Write(b4[:])
		dm.WriteByte(includeNull)

		s := &Segment{}
		require.ErrorContains(t, s.decodeDocmap(dm.Bytes()), "truncated include value data")
	})
}

func TestDecodeCdcRejectsHugeEventCount(t *testing.T) {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.LittleEndian, cdcMagic)
	_ = binary.Write(&body, binary.LittleEndian, int32(types.T_int64))
	_ = binary.Write(&body, binary.LittleEndian, uint32(0))    // nIncl
	_ = binary.Write(&body, binary.LittleEndian, int64(1<<40)) // huge event count
	sum := crc32.ChecksumIEEE(body.Bytes())
	_ = binary.Write(&body, binary.LittleEndian, sum)

	_, err := DecodeCdc(body.Bytes())
	require.Error(t, err)
	require.ErrorContains(t, err, "event count exceeds payload size")
}

func loadFreshTestSegment(t *testing.T, docs []Doc) *Segment {
	t.Helper()
	seg, err := BuildSegmentFromDocs("seg0", int32(types.T_int64), docs, tokenizer.NewSimpleTokenizer())
	require.NoError(t, err)
	blob, err := seg.Serialize()
	require.NoError(t, err)
	loaded, err := Deserialize("seg0", bytes.NewReader(blob))
	require.NoError(t, err)
	t.Cleanup(func() {
		if loaded.dict != nil {
			_ = loaded.dict.Close()
		}
	})
	return loaded
}

func TestWANDAndMergePropagateCorruptPostingBlocks(t *testing.T) {
	docs := make([]Doc, 200)
	for i := range docs {
		docs[i] = Doc{Pk: int64(i + 1), Text: []byte("needle common")}
	}

	t.Run("truncated posting block errors in SearchBoolean, StreamQuery, and MERGE", func(t *testing.T) {
		loaded := loadFreshTestSegment(t, docs)
		// Corrupt the encoded blocks slice in place (all 0x80 continuation bytes ->
		// binary.Uvarint fails with n<=0 so fillBlockData decodes 0/128 docs).
		corruptBlocks := bytes.Repeat([]byte{0x80}, len(loaded.blocks))
		loaded.blocks = corruptBlocks

		idx := NewIndex([]*Segment{loaded}, nil)

		// Top-K disjunctive WAND search (searchWANDInto) must surface a decode error, never silent empty/wrong results.
		_, err := idx.SearchQuery([]byte("needle common"), true, ParserDefault, BM25, 10, nil)
		require.Error(t, err)
		require.ErrorContains(t, err, "truncated posting block")

		// Conjunctive Boolean (+needle +common), prefix (need*), and full Boolean (+needle -missing)
		// must also surface the posting block decode error.
		_, err = idx.SearchQuery([]byte("+needle +common"), true, ParserDefault, BM25, 10, nil)
		require.Error(t, err)
		require.ErrorContains(t, err, "truncated posting block")

		_, err = idx.SearchQuery([]byte("need*"), true, ParserDefault, BM25, 10, nil)
		require.Error(t, err)
		require.ErrorContains(t, err, "truncated posting block")

		_, err = idx.SearchQuery([]byte("+(needle common) -missing"), true, ParserDefault, BM25, 10, nil)
		require.Error(t, err)
		require.ErrorContains(t, err, "truncated posting block")

		// Unbounded stream WAND (streamWAND) must surface the same decode error.
		err = idx.StreamQuery([]byte("needle common"), true, ParserDefault, BM25, nil, false, func(*vectorindex.SearchOutput) error {
			return nil
		})
		require.Error(t, err)
		require.ErrorContains(t, err, "truncated posting block")

		// MERGE / ReconstructLiveDocs must also fail loudly instead of silently dropping docs.
		var mergeErr error
		for _, derr := range idx.ReconstructLiveDocs(false) {
			if derr != nil {
				mergeErr = derr
				break
			}
		}
		require.Error(t, mergeErr)
		require.ErrorContains(t, mergeErr, "truncated posting block")
	})

	t.Run("multi-segment truncated posting block errors in SearchQuery, StreamQuery, and MERGE", func(t *testing.T) {
		good := loadFreshTestSegment(t, docs[:10])
		corrupt := loadFreshTestSegment(t, docs[10:20])
		corrupt.blocks = bytes.Repeat([]byte{0x80}, len(corrupt.blocks))

		idx := NewIndex([]*Segment{good, corrupt}, nil)
		_, err := idx.SearchQuery([]byte("needle common"), true, ParserDefault, BM25, 5, nil)
		require.Error(t, err)
		require.ErrorContains(t, err, "truncated posting block")

		err = idx.StreamQuery([]byte("needle common"), true, ParserDefault, BM25, nil, false, func(*vectorindex.SearchOutput) error {
			return nil
		})
		require.Error(t, err)
		require.ErrorContains(t, err, "truncated posting block")

		var mergeErr error
		for _, derr := range idx.ReconstructLiveDocs(true) {
			if derr != nil {
				mergeErr = derr
				break
			}
		}
		require.Error(t, mergeErr)
		require.ErrorContains(t, mergeErr, "truncated posting block")
	})

	t.Run("truncated positions error in MERGE ReconstructLiveDocs", func(t *testing.T) {
		loaded := loadFreshTestSegment(t, docs[:20])
		// Corrupt positions with unfinished varints while keeping blocks intact.
		loaded.positions = bytes.Repeat([]byte{0x80}, len(loaded.positions))
		idx := NewIndex([]*Segment{loaded}, nil)

		var mergeErr error
		for _, derr := range idx.ReconstructLiveDocs(false) {
			if derr != nil {
				mergeErr = derr
				break
			}
		}
		require.Error(t, mergeErr)
		require.ErrorContains(t, mergeErr, "corrupt position")
	})

	t.Run("wandIter skipTo partial decode sets sticky error instead of reading stale bDocs", func(t *testing.T) {
		loaded := loadFreshTestSegment(t, docs)
		// Leave "needle"'s block 0 intact and corrupt ONLY its block 1 bytes in
		// loaded.blocks so initial refresh succeeds while skipTo(150) fails loudly.
		loaded.blocks = append([]byte(nil), loaded.blocks...)
		tp, ok := loaded.LookupLoaded("needle")
		require.True(t, ok)
		require.GreaterOrEqual(t, len(tp.blockOff), 3)
		for i := tp.blockOff[1]; i < tp.blockOff[2]; i++ {
			tp.blockData[i] = 0x80
		}

		src, buf, ok := loaded.lookupRanking("needle")
		require.True(t, ok)
		it := newWandIterBuf(src, buf)
		defer releaseWandIters([]*wandIter{it})
		require.NoError(t, it.err)
		it.skipTo(150)
		require.Error(t, it.err)
		require.ErrorContains(t, it.err, "truncated posting block")
		require.True(t, it.atEnd())
	})
}

type failingTokenizer struct {
	err error
}

func (f failingTokenizer) Tokenize(_ []byte) iter.Seq2[tokenizer.Token, error] {
	return func(yield func(tokenizer.Token, error) bool) {
		yield(tokenizer.Token{}, f.err)
	}
}

func TestCdcTokenizerPropagatesTokenizerErrors(t *testing.T) {
	wantErr := errors.New("injected tokenizer failure")

	_, err := tokenizeWords(failingTokenizer{err: wantErr}, []byte("hello world"))
	require.ErrorIs(t, err, wantErr)

	_, err = tokenizePhraseSlots(failingTokenizer{err: wantErr}, []byte("hello world"))
	require.ErrorIs(t, err, wantErr)

	tb, err := NewTailBuilder(int32(types.T_int64), 100, 0, t.TempDir(), func(string) ([]WordPos, error) {
		return nil, wantErr
	})
	require.NoError(t, err)
	defer tb.Cleanup()

	cdc := NewCdc(int32(types.T_int64))
	cdc.Insert(int64(1), "hello world", nil)
	err = tb.AddBatch(cdc)
	require.ErrorIs(t, err, wantErr)
}
