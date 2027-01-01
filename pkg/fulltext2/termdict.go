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
	"bytes"
	"errors"
	"slices"
	"strings"
	"sync"

	"github.com/blevesearch/vellum"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/util"
)

// termDict is the on-disk / loaded term dictionary of a segment: a vellum FST
// mapping each indexed term to a uint64 value (the term's posting-offset; df is
// read from the posting-list header). It is the compact, sorted realization of
// the backbone described in doc.go — the build side accumulates terms in a Go
// map (Segment.terms), then buildTermDictFST encodes the sorted keys into this
// FST for storage and query.
//
// vellum is byte-oriented, and UTF-8 byte order equals Unicode code-point order,
// so terms sorted with Go's ordinary string sort (Segment.sortedTerms) are in
// exactly the ascending byte order vellum's builder requires — Chinese / CJK
// terms need no special handling, and prefix iteration works on whole-token
// (character-boundary) prefixes.
type termDict struct {
	fst *vellum.FST
	// readers holds vellum readers, which keep their traversal state between lookups
	// so an exact lookup does not allocate. A reader serves one goroutine at a time.
	readers sync.Pool
	// prefixIters pools FSTIterator instances and start/end scratch buffers for
	// bounded-key prefix scans so repeated multi-segment queries reuse stacks via Reset.
	prefixIters sync.Pool
}

// maxPooledPrefixIterKeyBytes caps the iterator key/stack capacity returned to
// termDict.prefixIters so scanning large json_value leaves (up to 128 KiB) never
// retains multi-megabyte vellum state stacks in the pool.
const maxPooledPrefixIterKeyBytes = 256

type pooledPrefixIter struct {
	it       *vellum.FSTIterator
	startBuf []byte
	endBuf   []byte
}

// MaxTermDictKeyBytes is the FULLTEXT2 limit for a single dictionary key,
// measured in bytes (for json_value, one whole decoded JSON string). Vellum
// retains an unfinished node per byte, about 80 MiB for a 1 MiB key. Cap that
// stack at roughly 10 MiB per builder, independent of transient free heap.
// Never truncate or hash a key: exact and prefix lookups both need its bytes.
const MaxTermDictKeyBytes = 128 << 10

const termDictKeyTooLargePrefix = "fulltext2: dictionary key is "

func termDictKeyTooLargeError(n int) error {
	return moerr.NewInvalidInputNoCtxf(
		"%s%d bytes, maximum is %d bytes", termDictKeyTooLargePrefix, n, MaxTermDictKeyBytes)
}

// IsTermDictKeyTooLarge reports whether err rejected a dictionary key exceeding MaxTermDictKeyBytes.
func IsTermDictKeyTooLarge(err error) bool {
	var me *moerr.Error
	return errors.As(err, &me) && me != nil &&
		me.ErrorCode() == moerr.ErrInvalidInput &&
		strings.HasPrefix(me.Error(), "invalid input: "+termDictKeyTooLargePrefix)
}

// buildTermDictFST encodes ascending (term → value) pairs into vellum FST bytes.
// terms must be in ascending byte order (Segment.sortedTerms) and unique, and
// len(values) must equal len(terms); values[i] is term[i]'s posting-offset.
func buildTermDictFST(terms []string, values []uint64) ([]byte, error) {
	// Check before constructing the FST, including for CDC and compacted segments.
	for _, term := range terms {
		if len(term) > MaxTermDictKeyBytes {
			return nil, termDictKeyTooLargeError(len(term))
		}
	}
	var buf bytes.Buffer
	b, err := vellum.New(&buf, nil)
	if err != nil {
		return nil, err
	}
	for i, t := range terms {
		if err = b.Insert([]byte(t), values[i]); err != nil {
			return nil, err
		}
	}
	if err = b.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// loadTermDict wraps FST bytes (as produced by buildTermDictFST) for query. The
// returned dict references data directly, so data must outlive the dict; Close
// releases the FST.
func loadTermDict(data []byte) (*termDict, error) {
	fst, err := vellum.Load(data)
	if err != nil {
		return nil, err
	}
	return &termDict{fst: fst}, nil
}

// get returns the value (posting-offset) for an exact term, or ok=false if the
// term is absent.
func (d *termDict) get(term string) (val uint64, ok bool, err error) {
	r, _ := d.readers.Get().(*vellum.Reader)
	if r == nil {
		if r, err = d.fst.Reader(); err != nil {
			return 0, false, err
		}
	}
	// vellum only reads the key, so it can view the string's bytes.
	val, ok, err = r.Get(util.UnsafeStringToBytes(term))
	d.readers.Put(r)
	return val, ok, err
}

// len returns the number of terms in the dictionary.
func (d *termDict) len() int { return d.fst.Len() }

// prefixIter returns an ascending iterator over every term that begins with
// prefix (the `word*` enumeration). An empty prefix iterates the whole dict. The
// caller must Close the iterator. A nil iterator with ok=false means the prefix
// matched nothing.
func (d *termDict) prefixIter(prefix string) (it *vellum.FSTIterator, ok bool, err error) {
	start := []byte(prefix)
	it, err = d.fst.Iterator(start, prefixSuccessor(start))
	if err == vellum.ErrIteratorDone {
		return nil, false, nil // no term with this prefix
	}
	if err != nil {
		return nil, false, err
	}
	return it, true, nil
}

// prefixSuccessor returns the smallest byte string strictly greater than every
// string having prefix as a prefix — i.e. the exclusive upper bound for a prefix
// range scan: copy the prefix, increment the last byte that is < 0xFF, and drop
// the trailing 0xFF bytes. Returns nil (an open upper bound → iterate to the end
// of the FST) when prefix is empty or all 0xFF, both of which have no finite
// successor.
func prefixSuccessorInPlace(buf []byte) []byte {
	for i := len(buf) - 1; i >= 0; i-- {
		if buf[i] < 0xFF {
			buf[i]++
			return buf[:i+1]
		}
	}
	return nil
}

func prefixSuccessor(prefix []byte) []byte {
	end := make([]byte, len(prefix))
	copy(end, prefix)
	return prefixSuccessorInPlace(end)
}

// acquireRangeIter acquires a pooled FSTIterator over [startKey, end).
// When usePrefixSucc is true, end is computed as prefixSuccessor(endKey);
// otherwise endKey is used directly as the exclusive upper bound.
func (d *termDict) acquireRangeIter(startKey string, endKey []byte, usePrefixSucc bool) (p *pooledPrefixIter, ok bool, err error) {
	p, _ = d.prefixIters.Get().(*pooledPrefixIter)
	if p == nil {
		p = &pooledPrefixIter{}
	}
	p.startBuf = append(p.startBuf[:0], startKey...)
	var end []byte
	if usePrefixSucc {
		p.endBuf = append(p.endBuf[:0], endKey...)
		end = prefixSuccessorInPlace(p.endBuf)
	} else if len(endKey) > 0 {
		p.endBuf = append(p.endBuf[:0], endKey...)
		end = p.endBuf
	}
	if p.it == nil {
		p.it = new(vellum.FSTIterator)
	}
	err = p.it.Reset(d.fst, p.startBuf, end, nil)
	if err == vellum.ErrIteratorDone {
		d.releasePrefixIter(p, max(len(startKey), len(endKey)), nil)
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return p, true, nil
}

func (d *termDict) acquirePrefixIter(prefix string) (*pooledPrefixIter, bool, error) {
	return d.acquireRangeIter(prefix, util.UnsafeStringToBytes(prefix), true)
}

func (d *termDict) acquirePrefixFromIter(startKey, prefix string) (*pooledPrefixIter, bool, error) {
	return d.acquireRangeIter(startKey, util.UnsafeStringToBytes(prefix), true)
}

func (d *termDict) releasePrefixIter(p *pooledPrefixIter, maxKeyCap int, err error) {
	if p == nil || err != nil {
		return
	}
	if p.it != nil {
		if tail, _ := p.it.Current(); cap(tail) > maxKeyCap {
			maxKeyCap = cap(tail)
		}
	}
	if maxKeyCap > maxPooledPrefixIterKeyBytes ||
		cap(p.startBuf) > maxPooledPrefixIterKeyBytes ||
		cap(p.endBuf) > maxPooledPrefixIterKeyBytes {
		return
	}
	d.prefixIters.Put(p)
}

// forEachPrefixPosting visits a prefix's postings in dictionary order. On a
// loaded segment the iterator already carries the posting-directory offset:
// resolving the same key with FST.Get again needlessly walks the FST a second
// time. The callback must not retain the transient posting or its mmap views
// beyond the segment's lifetime.
func (s *Segment) forEachPrefixPosting(prefix string, fn func(string, *termPostings)) error {
	if s.dict == nil {
		for _, term := range s.PrefixRange(prefix) {
			if pl, ok := s.lookup(term); ok {
				s.trace.expanded()
				fn(term, pl)
			}
		}
		return nil
	}
	it, ok, err := s.dict.prefixIter(prefix)
	if err != nil || !ok {
		return err
	}
	defer func() { _ = it.Close() }()
	for {
		term, off := it.Current()
		if off < uint64(len(s.ranking)) {
			if pl, valid := s.decodeTermEntry(int(off)); valid {
				s.trace.expanded()
				fn(string(term), pl)
			}
		}
		if err := it.Next(); err == vellum.ErrIteratorDone {
			return nil
		} else if err != nil {
			return err
		}
	}
}

// forEachPrefixSourceUntil calls fn for every term starting with prefix whose postings
// pass validation, as forEachPrefixPosting does, without decoding block metadata.
// The term bytes are valid only during fn. If stop returns true, the walk
// returns errStreamStopped.
func (s *Segment) forEachPrefixSourceUntil(prefix string, stop func() bool, fn func([]byte, termSource)) error {
	return s.forEachPrefixSourceIndexedUntil(prefix, stop, func(_ int, t []byte, valid bool, src termSource) bool {
		if valid {
			fn(t, src)
		}
		return true
	})
}

// forEachPrefixSourceIndexedUntil is forEachPrefixSourceUntil with the zero-based
// dictionary entry index of each term in this segment's prefix scan (counting every
// FST entry in deterministic order so indices align 1-to-1 with globalStats.prefixDFs
// even when directory validation marks a corrupt entry valid=false). Returning false
// from fn stops iteration early without error.
func (s *Segment) forEachPrefixSourceIndexedUntil(prefix string, stop func() bool, fn func(int, []byte, bool, termSource) bool) error {
	if stop != nil && stop() {
		return errStreamStopped
	}
	if s.dict == nil {
		idx := 0
		for _, term := range s.PrefixRange(prefix) {
			if stop != nil && stop() {
				return errStreamStopped
			}
			if tp, ok := s.terms[term]; ok {
				s.trace.expanded()
				if !fn(idx, util.UnsafeStringToBytes(term), true, s.sourceOf(tp)) {
					return nil
				}
				idx++
			}
		}
		return nil
	}
	p, ok, err := s.dict.acquirePrefixIter(prefix)
	if err != nil || !ok {
		return err
	}
	maxKeyCap := len(prefix)
	var iterErr error
	defer func() {
		s.dict.releasePrefixIter(p, maxKeyCap, iterErr)
	}()
	it := p.it
	idx := 0
	for {
		if stop != nil && stop() {
			return errStreamStopped
		}
		term, off := it.Current()
		if c := cap(term); c > maxKeyCap {
			maxKeyCap = c
		}
		var src termSource
		dir, valid := s.validatedPhraseDirectoryAt(off)
		if valid {
			s.trace.expanded()
			src = termSource{trace: s.trace, dir: dir, df: dir.df, maxTf: dir.maxTf, minDocLen: dir.minDocLen}
		}
		if !fn(idx, term, valid, src) {
			return nil
		}
		idx++
		if stop != nil && stop() {
			return errStreamStopped
		}
		if err := it.Next(); err == vellum.ErrIteratorDone {
			return nil
		} else if err != nil {
			iterErr = err
			return err
		}
	}
}

// prefixRangeFrom returns s's sorted in-memory terms starting with prefix that
// are >= startKey, without scanning entries strictly before startKey.
func (s *Segment) prefixRangeFrom(startKey, prefix string) []string {
	if prefix == "" && startKey == "" {
		return s.sortedTerms
	}
	lo, _ := slices.BinarySearch(s.sortedTerms, startKey)
	if prefix == "" {
		return s.sortedTerms[lo:]
	}
	hi := lo
	for hi < len(s.sortedTerms) && strings.HasPrefix(s.sortedTerms[hi], prefix) {
		hi++
	}
	return s.sortedTerms[lo:hi]
}

// countPrefixEntriesBefore counts the exact number of dictionary entries in s
// matching prefix that lie in [startKey, curTerm). Used only when a concurrent
// worker completes a startKey-anchored prefix merge after this segment has
// already stepped past startKey.
func (s *Segment) countPrefixEntriesBefore(prefix, startKey string, curTerm []byte) (int, error) {
	if s.dict == nil {
		terms := s.prefixRangeFrom(startKey, prefix)
		n := 0
		for i := 0; i < len(terms) && bytes.Compare(util.UnsafeStringToBytes(terms[i]), curTerm) < 0; i++ {
			if _, ok := s.terms[terms[i]]; ok {
				n++
			}
		}
		return n, nil
	}
	p, ok, err := s.dict.acquireRangeIter(startKey, curTerm, false)
	if err != nil || !ok {
		return 0, err
	}
	maxKeyCap := max(len(startKey), len(curTerm))
	var iterErr error
	defer func() {
		s.dict.releasePrefixIter(p, maxKeyCap, iterErr)
	}()
	it := p.it
	n := 0
	for {
		term, _ := it.Current()
		if c := cap(term); c > maxKeyCap {
			maxKeyCap = c
		}
		n++
		if err := it.Next(); err == vellum.ErrIteratorDone {
			return n, nil
		} else if err != nil {
			iterErr = err
			return 0, err
		}
	}
}

// forEachTermInRange streams every term in the inclusive [lo,hi] range through fn
// WITHOUT materializing the range as a []string the way rangeTerms does. For a
// high-cardinality key an inequality's range IS most of that key's vocabulary,
// so the materializing form is only safe when the caller already bounds it.
func (d *termDict) forEachTermInRange(lo, hi string, fn func(term string) (bool, error)) error {
	if lo > hi {
		return nil
	}
	// vellum's upper bound is exclusive; one 0x00 past hi makes it inclusive,
	// since no term sorts between hi and hi+"\x00".
	end := append([]byte(hi), 0x00)
	it, err := d.fst.Iterator([]byte(lo), end)
	if err == vellum.ErrIteratorDone {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	for {
		term, _ := it.Current()
		goOn, err := fn(string(term))
		if err != nil {
			return err
		}
		if !goOn {
			return nil
		}
		if err := it.Next(); err == vellum.ErrIteratorDone {
			return nil
		} else if err != nil {
			return err
		}
	}
}

// forEachTerm streams every term (ascending) through fn WITHOUT materializing the whole
// vocabulary as a []string — so a large high-cardinality
// index's MERGE reconstruction (forEachPosting) doesn't spike O(vocabulary) of strings.
func (d *termDict) forEachTerm(fn func(term string) error) error {
	return d.forEachEntry(func(term string, _ uint64) error { return fn(term) })
}

func (d *termDict) forEachEntry(fn func(term string, offset uint64) error) error {
	it, ok, err := d.prefixIter("")
	if err != nil || !ok {
		return err
	}
	defer func() { _ = it.Close() }()
	for {
		term, offset := it.Current()
		if err := fn(string(term), offset); err != nil {
			return err
		}
		if err := it.Next(); err == vellum.ErrIteratorDone {
			break
		} else if err != nil {
			return err
		}
	}
	return nil
}

// Close releases the FST. Safe on a nil dict.
func (d *termDict) Close() error {
	if d == nil || d.fst == nil {
		return nil
	}
	return d.fst.Close()
}
