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

package bytejson

import (
	"context"
	"strconv"
	"strings"
)

const (
	// A cancellable parse or write checks its context once per
	// jsonParseChunk bytes or jsonParseItems tokens or values.
	jsonParseChunk = 64 << 10
	jsonParseItems = 256
	// Inputs up to jsonParseFastLimit bytes take the ordinary parse, which
	// cannot take long and reports a syntax error with the whole text.
	jsonParseFastLimit = 1024
)

// ParseFromByteSliceWithCancellation parses a SQL expression's text document.
// The result owns its bytes, and cancellation is returned as ctx.Err().
func ParseFromByteSliceWithCancellation(ctx context.Context, data []byte) (ByteJson, error) {
	if ctx == nil || ctx.Done() == nil {
		return parseFromByteSliceWithContext(ctx, data)
	}
	if err := ctx.Err(); err != nil {
		return ByteJson{}, err
	}
	if len(data) <= jsonParseFastLimit {
		result, err := parseFromByteSliceWithContext(ctx, data)
		if err == nil {
			err = ctx.Err()
		}
		return result, err
	}
	p := parser{ctx: ctx, src: data}
	return p.writeBinaryWithCancellation()
}

func (p *parser) writeBinaryWithCancellation() (ByteJson, error) {
	p.cancel = true
	n, err := p.do()
	if err != nil {
		return ByteJson{}, err
	}
	defer n.Free()
	if err := p.ctx.Err(); err != nil {
		return ByteJson{}, err
	}

	w := byteJsonWriter{buf: make([]byte, 0, len(p.src)), cancel: &jsonWriteBudget{}}
	if _, _, err := w.writeNodeWithContext(p.ctx, true, n); err != nil {
		return ByteJson{}, err
	}
	if err := p.ctx.Err(); err != nil {
		return ByteJson{}, err
	}
	return ByteJson{Type: w.buf[0], Data: w.buf[1:]}, nil
}

type jsonWriteBudget struct {
	bytes, items int
}

func (b *jsonWriteBudget) check(ctx context.Context, bytes int) error {
	b.bytes += bytes
	b.items++
	if b.bytes >= jsonParseChunk || b.items >= jsonParseItems {
		b.bytes, b.items = 0, 0
		return ctx.Err()
	}
	return nil
}

type jsonKeySort struct {
	*groupSortKeys
	ctx    context.Context
	budget *jsonWriteBudget
}

func (g jsonKeySort) less(i, j int) (bool, error) {
	a, b := g.Keys[i], g.Keys[j]
	n := min(len(a), len(b))
	for begin := 0; begin < n; begin += jsonParseChunk {
		end := min(n, begin+jsonParseChunk)
		if err := g.budget.check(g.ctx, end-begin); err != nil {
			return false, err
		}
		if cmp := strings.Compare(a[begin:end], b[begin:end]); cmp != 0 {
			return cmp < 0, nil
		}
	}
	if err := g.budget.check(g.ctx, 0); err != nil {
		return false, err
	}
	return len(a) < len(b), nil
}

// siftDown restores the max heap below root. Every swap follows a comparison,
// so the comparison budget also bounds work spent moving key/value pairs.
func (g jsonKeySort) siftDown(root, end int) error {
	for root < end/2 {
		child := 2*root + 1
		if child+1 < end {
			less, err := g.less(child, child+1)
			if err != nil {
				return err
			}
			if less {
				child++
			}
		}
		less, err := g.less(root, child)
		if err != nil || !less {
			return err
		}
		g.Swap(root, child)
		root = child
	}
	return nil
}

func sortJSONKeysCancellable(ctx context.Context, budget *jsonWriteBudget, group *Group) error {
	g := jsonKeySort{(*groupSortKeys)(group), ctx, budget}
	n := g.Len()
	i := 1
	for ; i < n; i++ {
		less, err := g.less(i, i-1)
		if err != nil {
			return err
		}
		if less {
			break
		}
	}
	if i == n {
		return nil
	}
	// Heap sort bounds worst-case work without allocating scratch space.
	for root := n/2 - 1; root >= 0; root-- {
		if err := g.siftDown(root, n); err != nil {
			return err
		}
	}
	for end := n - 1; end > 0; end-- {
		g.Swap(0, end)
		if err := g.siftDown(0, end); err != nil {
			return err
		}
	}
	return nil
}

// shortJSONFloat keeps enough significant digits to distinguish every binary64
// rounding midpoint. A nonzero discarded digit breaks an exact midpoint tie.
func shortJSONFloat(ctx context.Context, text string) (string, error) {
	const significant = 799
	var mantissa [significant + 2]byte
	n, decimal, first, digits := 0, 0, -1, 0
	hasPoint, sticky, truncated := false, false, false
	i := 0
	if text[0] == '-' {
		mantissa[0] = '-'
		n++
		i++
	}
	firstDigit := n
	for ; i < len(text) && text[i] != 'e' && text[i] != 'E'; i++ {
		if i%jsonParseChunk == 0 {
			if err := ctx.Err(); err != nil {
				return "", err
			}
		}
		digit := text[i]
		if digit == '.' {
			hasPoint = true
			continue
		}
		if !hasPoint {
			decimal++
		}
		if first < 0 && digit != '0' {
			first = digits
		}
		digits++
		if first < 0 {
			continue
		}
		if n-firstDigit >= 19 && digit != '0' {
			truncated = true
		}
		if n-firstDigit < significant {
			mantissa[n] = digit
			n++
		} else {
			sticky = sticky || digit != '0'
		}
	}
	exp := 0
	if i < len(text) {
		i++
		negative := text[i] == '-'
		if negative || text[i] == '+' {
			i++
		}
		for ; i < len(text); i++ {
			if i%jsonParseChunk == 0 {
				if err := ctx.Err(); err != nil {
					return "", err
				}
			}
			// Match strconv's bounded exponent accumulation.
			if exp < 10000 {
				exp = 10*exp + int(text[i]-'0')
			}
		}
		if negative {
			exp = -exp
		}
	}
	if first < 0 {
		return string(mantissa[:firstDigit]) + "0e0", nil
	}
	if sticky {
		mantissa[n] = '1'
		n++
	}
	before := decimal - first
	if before > significant+1 && truncated {
		// strconv's fast path uses the full decimal position but its slow
		// path counts at most 800 digits before the point. Reproduce the
		// fast-path decision by checking its two 19-digit endpoints.
		prefix := mantissa[firstDigit : firstDigit+19]
		d, _ := strconv.ParseUint(string(prefix), 10, 64)
		power := int64(max(-2000, min(2000, exp+before-19)))
		lower := string(strconv.AppendInt(append([]byte(string(prefix)), 'e'), power, 10))
		upper := string(strconv.AppendInt(append(strconv.AppendUint(nil, d+1, 10), 'e'), power, 10))
		lo, _ := strconv.ParseFloat(lower, 64)
		hi, _ := strconv.ParseFloat(upper, 64)
		if lo != hi {
			before = significant + 1
		}
	}
	exp += before - (n - firstDigit)
	// Extreme exponents can be represented by a short equivalent overflow
	// or underflow; the existing number writer chooses the error/value.
	exp = max(-2000, min(2000, exp))
	return string(strconv.AppendInt(append(mantissa[:n], 'e'), int64(exp), 10)), nil
}
