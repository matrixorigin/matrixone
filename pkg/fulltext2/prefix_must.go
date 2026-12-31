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
	"math/bits"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/vectorindex"
)

func singlePrefixMustShape(q BoolQuery) bool {
	if len(q.must) < 2 || len(q.should)+len(q.mustNot)+len(q.adjust) != 0 {
		return false
	}
	for _, c := range q.must {
		if c.kind != clausePhrase || !isLonePrefixPhrase(c.phrase) {
			return false
		}
	}
	return true
}

func pureSinglePrefixMust(q BoolQuery) bool {
	if !singlePrefixMustShape(q) {
		return false
	}
	for _, c := range q.must {
		if !c.canDeferPhraseIDF() {
			return false
		}
	}
	return true
}

const prefixBitmapBudget = 4 << 20

// lonePrefixWidth counts cursor keys across all DAAT roles. Stop as soon as
// the query exceeds the limit, without allocating in proportion to its width.
func lonePrefixWidth(q BoolQuery) int {
	var keys [concurrentPrefixSlots]string
	prefixes := keys[:0]
	for _, clauses := range [...][]clause{q.must, q.should, q.mustNot} {
		for _, c := range clauses {
			if c.kind != clausePhrase || !isLonePrefixPhrase(c.phrase) || slices.Contains(prefixes, c.phrase[0].term) {
				continue
			}
			if len(prefixes) == len(keys) {
				return len(keys) + 1
			}
			prefixes = append(prefixes, c.phrase[0].term)
		}
	}
	return len(prefixes)
}

func prefixBitmapBytes(docs int64) int64 {
	if docs <= 0 {
		return 0
	}
	return 8 * ((docs-1)/64 + 1)
}

func prefixCursorsFit(width int, bitmapBytes int64) bool {
	return width <= 1 || (width <= concurrentPrefixSlots && bitmapBytes <= prefixBitmapBudget/int64(width))
}

func (idx *Index) admitsPrefixCursors(q BoolQuery) bool {
	width := lonePrefixWidth(q)
	var bitmapBytes int64
	if width > 1 && width <= concurrentPrefixSlots {
		bitmapBytes = idx.maxPrefixBitmapBytes()
	}
	return prefixCursorsFit(width, bitmapBytes)
}

func (idx *Index) maxPrefixBitmapBytes() int64 {
	var maxBytes int64
	for _, seg := range idx.segments {
		maxBytes = max(maxBytes, prefixBitmapBytes(seg.N))
	}
	return maxBytes
}

func (idx *Index) prefixMustWorkers(uniqueCount int) int {
	workers := min(len(idx.segments), int(vectorindex.GetConcurrency(int64(idx.threadsSearch))))
	workers = min(workers, max(1, concurrentPrefixSlots/uniqueCount))
	if workers <= 1 {
		return workers
	}
	// Each wide cursor can use one bitmap rounded up to whole words.
	// Run an oversized query serially to avoid multiplying its footprint.
	maxBitmapBytes := max(int64(1), idx.maxPrefixBitmapBytes())
	return min(workers, max(1, int(prefixBitmapBudget/maxBitmapBytes)/uniqueCount))
}

func (idx *Index) searchSinglePrefixMust(q BoolQuery, algo ScoreAlgo, k int, filter *prefilter) ([]Result, error) {
	stop := idx.stopFn()
	if stop != nil && stop() {
		return nil, errStreamStopped
	}
	prefixes := make([]string, 0, len(q.must))
	clauseUnique := make([]int, len(q.must))
	uniqueIndex := make(map[string]int)
	for i, c := range q.must {
		prefix := c.phrase[0].term
		u, ok := uniqueIndex[prefix]
		if !ok {
			u = len(prefixes)
			prefixes = append(prefixes, prefix)
			uniqueIndex[prefix] = u
		}
		clauseUnique[i] = u
	}
	n := len(prefixes)
	workers := idx.prefixMustWorkers(n)
	counts := make([]int, n*workers)
	top := &phraseTopK{k: int(min(int64(k), idx.globalN)), algo: algo, avg: idx.globalAvgDocLen}
	if workers <= 1 {
		for si := range idx.segments {
			if stop != nil && stop() {
				return nil, errStreamStopped
			}
			idx.scanSinglePrefixMust(si, prefixes, counts, top, filter, stop, top.offer)
		}
	} else {
		idx.collectPhraseParallel(top, workers, func(w, si int, state *phraseWorker) {
			if stop != nil && stop() {
				return
			}
			idx.scanSinglePrefixMust(si, prefixes, counts[w*n:(w+1)*n], &state.local, filter, stop, state.offer)
		})
	}
	if stop != nil && stop() {
		return nil, errStreamStopped
	}
	if len(top.hits) == 0 {
		return nil, nil
	}
	for i, count := range counts[n:] {
		counts[i%n] += count
	}
	idf2 := make([]float64, n)
	for u, df := range counts[:n] {
		idf2[u] = idfSquared(idx.globalN, df)
	}
	// Every hit has TF 1 in every clause, so all positive contributions
	// preserve the common raw factor order, possibly collapsing ties.
	return top.resultsForFactors(idx.segments, func(factor float64) float32 {
		var score float32
		for i, c := range q.must {
			// Round each weighted contribution before adding, as evalBoolean does.
			score += float32(c.weight * float32(idf2[clauseUnique[i]]*factor))
		}
		return score
	}), nil
}

func (idx *Index) scanSinglePrefixMust(si int, prefixes []string, counts []int, top *phraseTopK, filter *prefilter, stop func() bool, offer func(phraseCandidate)) {
	if stop != nil && stop() {
		return
	}
	seg, live := idx.segments[si], idx.liveOrd[si]
	allow := mkAllow(seg, filter)
	emit := func(ord int64) {
		if allowed(allow, ord) {
			factor := 1.0
			if top.algo == BM25 {
				factor = bm25Factor(1, seg.docLen[ord], top.avg)
			}
			offer(phraseCandidate{docLoc: docLoc{si: si, ord: ord}, rawFactor: factor})
		}
	}

	var small [4]daatPrefixPresenceIter
	cursors := small[:0]
	allWide := true
	for _, prefix := range prefixes {
		if stop != nil && stop() {
			return
		}
		it := seg.newDAATPrefixPresenceIterUntil(prefix, stop)
		if stop != nil && stop() {
			return
		}
		it.skipTo(0)
		allWide = allWide && it.wide != nil
		cursors = append(cursors, it)
	}
	if allWide {
		scanWidePrefixMust(cursors, counts, live, stop, emit)
		return
	}

	// Count each live presence while merging the streams. An exhausted prefix
	// rules out more intersections here, but the others still feed global DF.
	for iter := 0; ; iter++ {
		if stop != nil && iter&255 == 0 && stop() {
			return
		}
		doc := int64(daatEOF)
		for i := range cursors {
			doc = min(doc, cursors[i].ord)
		}
		if doc == daatEOF {
			return
		}
		isLive := live.live(doc)
		matches := 0
		for i := range cursors {
			if cursors[i].ord == doc {
				if isLive {
					counts[i]++
					matches++
				}
				cursors[i].advance()
			}
		}
		if matches == len(cursors) {
			emit(doc)
		}
	}
}

func scanWidePrefixMust(cursors []daatPrefixPresenceIter, counts []int, live docBitset, stop func() bool, emit func(int64)) {
	for i := range cursors {
		if cursors[i].wide.df == 0 {
			// In particular a failed dictionary scan may leave a nil bitmap.
			for j := range cursors {
				counts[j] += cursors[j].wide.liveDF(live)
			}
			return
		}
	}
	if live == nil {
		for i := range cursors {
			counts[i] += cursors[i].wide.df
		}
	}
	for w, word := range cursors[0].wide.docs {
		if stop != nil && w&3 == 0 && stop() {
			return
		}
		if live != nil {
			word &= live[w]
			counts[0] += bits.OnesCount64(word)
		}
		for i := 1; i < len(cursors); i++ {
			other := cursors[i].wide.docs[w]
			if live != nil {
				other &= live[w]
				counts[i] += bits.OnesCount64(other)
			}
			word &= other
		}
		for word != 0 {
			emit(int64(w*64 + bits.TrailingZeros64(word)))
			word &= word - 1
		}
	}
}
