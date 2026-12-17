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

package types

import (
	"encoding/binary"
	"math"
	"math/big"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/json"
)

// The exact text of a vecf8/vecf4 cell is a JSON object with its parts as stored:
//
//	{"g": 0.0032617, "s": [0.5, 2], "v": [1, 3, 4, 5, ..., 2, 3, ...]}
//
// "v" holds the element values (E4M3 for vecf8, E2M1 for vecf4), "s" one scale value per
// block of 32 (vecf8) or 16 (vecf4) elements, the last block shorter (E8M0 for vecf8, UE4M3
// for vecf4), and "g" the global scale, always 1 for vecf8.
// Element i decodes as v[i] * s[i/blockSize] * g. Every number is the shortest float32
// text, so parsing the text rebuilds the same cell bytes, without quantization.

// IsBlockScaledJSON reports whether s is the exact text form (a JSON object) rather than a
// "[...]" list of values or the sparse "{i:v,...}/N" form, which ends with the dimension
// where an object ends with "}".
func IsBlockScaledJSON(s string) bool {
	t := strings.Trim(s, " \t\r\n")
	return strings.HasPrefix(t, "{") && strings.HasSuffix(t, "}")
}

// BlockScaledToJSON returns the exact text of a cell.
func BlockScaledToJSON(cell []byte) (string, error) {
	c, err := ParseBlockScaledCell(cell)
	if err != nil {
		return "", err
	}
	out := make([]byte, 0, 16+len(c.Scales)*8+c.Dim*6)
	out = append(out, `{"g":`...)
	out = strconv.AppendFloat(out, float64(c.Global), 'g', -1, 32)
	out = append(out, `,"s":[`...)
	for b := range c.Scales {
		if b > 0 {
			out = append(out, ',')
		}
		out = strconv.AppendFloat(out, float64(blockScaleValue(c.Format, c.Scales[b])), 'g', -1, 32)
	}
	out = append(out, `],"v":[`...)
	for i := 0; i < c.Dim; i++ {
		if i > 0 {
			out = append(out, ',')
		}
		out = strconv.AppendFloat(out, float64(blockScaledElemValue(&c, i)), 'g', -1, 32)
	}
	return string(append(out, "]}"...)), nil
}

// BlockScaledDim returns the dimension in a cell's header, 0 for a cell too short to hold one.
func BlockScaledDim(cell []byte) int {
	if len(cell) < BlockScaledHeaderSize {
		return 0
	}
	return int(binary.LittleEndian.Uint32(cell[4:8]))
}

// blockScaledElemValue is element i's code value, before the block and global scales.
func blockScaledElemValue(c *BlockScaledCell, i int) float32 {
	if c.Format == BlockScaledMXFP8 {
		return f8e4m3Values[c.Elems[i]]
	}
	return f4e2m1Pairs[c.Elems[i/2]][i%2]
}

// blockScaledJSON is the exact text; an unknown key is an error.
type blockScaledJSON struct {
	G json.RawMessage   `json:"g"`
	S []json.RawMessage `json:"s"`
	V []json.RawMessage `json:"v"`
}

// BlockScaledFromJSON builds the cell of format f from its exact text: every scale and
// element must be a value of its code, so nothing is rounded.
func BlockScaledFromJSON(f BlockScaledFormat, s string) ([]byte, error) {
	invalid := func(format string, args ...any) error {
		return moerr.NewInvalidInputNoCtxf("%s exact text: "+format, append([]any{f}, args...)...)
	}
	var doc blockScaledJSON
	if err := json.UnmarshalStrict([]byte(s), &doc); err != nil {
		return nil, invalid(`not a JSON object of "g", "s" and "v"`)
	}
	dim := len(doc.V)
	if dim == 0 {
		return nil, invalid(`"v" must list at least one value`)
	}
	if dim > MaxArrayDimension {
		return nil, invalid("dimension %d exceeds %d", dim, MaxArrayDimension)
	}
	nScales := BlockScaledScaleCount(f, dim)
	if len(doc.S) != nScales {
		return nil, invalid(`"s" has %d scales, want %d for %d values`, len(doc.S), nScales, dim)
	}
	if doc.G == nil {
		return nil, invalid(`"g" is required`)
	}
	global, err := parseBlockScaledNumber(doc.G)
	if err != nil {
		return nil, invalid(`"g": %v`, err)
	}
	if f == BlockScaledMXFP8 && global != 1 {
		return nil, invalid(`"g" is %v, vecf8's global scale is 1`, global)
	}
	cell := make([]byte, BlockScaledCellSize(f, dim))
	cell[0] = blockScaledVersion
	cell[1] = byte(f)
	binary.LittleEndian.PutUint32(cell[4:8], uint32(dim))
	binary.LittleEndian.PutUint32(cell[8:12], math.Float32bits(global))
	scales := cell[BlockScaledHeaderSize : BlockScaledHeaderSize+nScales]
	elems := cell[BlockScaledHeaderSize+nScales:]
	for b, num := range doc.S {
		sv, err := parseBlockScaledNumber(num)
		if err != nil {
			return nil, invalid("scale %d: %v", b, err)
		}
		code, ok := blockScaleCode(f, sv)
		if !ok {
			return nil, invalid("scale %d (%v) is not a %s", b, sv, map[BlockScaledFormat]string{BlockScaledMXFP8: "power of two in [2^-127, 2^127]", BlockScaledNVFP4: "non-negative E4M3 value"}[f])
		}
		scales[b] = code
	}
	for i, num := range doc.V {
		v, err := parseBlockScaledNumber(num)
		if err != nil {
			return nil, invalid("value %d: %v", i, err)
		}
		c, ok := blockElemCode(f, v)
		if !ok {
			return nil, invalid("value %d (%v) is not an %s value", i, v, map[BlockScaledFormat]string{BlockScaledMXFP8: "E4M3", BlockScaledNVFP4: "E2M1"}[f])
		}
		if f == BlockScaledMXFP8 {
			elems[i] = c
		} else {
			elems[i/2] |= c << (4 * (i % 2))
		}
	}
	// the cell rules of a stored cell: scales, global, decoded values finite
	if _, err := ParseBlockScaledCell(cell); err != nil {
		return nil, err
	}
	return cell, nil
}

// parseBlockScaledNumber reads a JSON number (not a string) as a finite float32 that the
// number denotes without rounding: its exact value, or the shortest float32 or float64 text
// of that value.
func parseBlockScaledNumber(n json.RawMessage) (float32, error) {
	if len(n) == 0 || !(n[0] == '-' || (n[0] >= '0' && n[0] <= '9')) {
		return 0, moerr.NewInvalidInputNoCtxf("%s is not a number", string(n))
	}
	text := string(n)
	v, err := strconv.ParseFloat(text, 32)
	if err != nil || math.IsInf(v, 0) || math.IsNaN(v) {
		return 0, moerr.NewInvalidInputNoCtxf("%s is not a finite float32", text)
	}
	if !denotesFloat32(text, float32(v)) {
		return 0, moerr.NewInvalidInputNoCtxf("%s is not a float32 value", text)
	}
	return float32(v), nil
}

// denotesFloat32 reports whether the decimal number text is v's value, or v's shortest
// float32 or float64 text, up to notation.
func denotesFloat32(text string, v float32) bool {
	short32 := strconv.FormatFloat(float64(v), 'g', -1, 32)
	short64 := strconv.FormatFloat(float64(v), 'g', -1, 64)
	if text == short32 || text == short64 {
		return true
	}
	if v == 0 {
		// a zero mantissa; any exponent
		mantissa, _, _ := strings.Cut(strings.ToLower(text), "e")
		return strings.Trim(mantissa, "-+0.") == ""
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok {
		return false
	}
	for _, s := range []string{short32, short64} {
		if w, ok := new(big.Rat).SetString(s); ok && r.Cmp(w) == 0 {
			return true
		}
	}
	return r.Cmp(new(big.Rat).SetFloat64(float64(v))) == 0
}

// Code lookups by value bits: the finite E4M3, E2M1 and E8M0 codes; +0 is code 0.
var (
	f8e4m3CodeOf = map[uint32]uint8{}
	f4e2m1CodeOf = map[uint32]uint8{}
	e8m0CodeOf   = map[uint32]uint8{}
)

func init() {
	for c := 255; c >= 0; c-- {
		if c&0x7f != f8e4m3NaN {
			f8e4m3CodeOf[math.Float32bits(f8e4m3Values[c])] = uint8(c)
		}
		if c != 255 { // 255 is the E8M0 NaN
			e8m0CodeOf[math.Float32bits(e8m0Values[c])] = uint8(c)
		}
	}
	for c := 15; c >= 0; c-- {
		f4e2m1CodeOf[math.Float32bits(Float4(uint8(c)).ToFloat32())] = uint8(c)
	}
}

// blockScaleCode returns the scale code whose value is v: E8M0 for vecf8, a non-negative
// E4M3 value for vecf4.
func blockScaleCode(f BlockScaledFormat, v float32) (uint8, bool) {
	if f == BlockScaledMXFP8 {
		c, ok := e8m0CodeOf[math.Float32bits(v)]
		return c, ok
	}
	c, ok := f8e4m3CodeOf[math.Float32bits(v)]
	return c, ok && c <= f8e4m3MaxBits
}

// blockElemCode returns the element code whose value is v; -0 is the negative-zero code, so
// the text of a stored cell restores its bytes.
func blockElemCode(f BlockScaledFormat, v float32) (uint8, bool) {
	if f == BlockScaledMXFP8 {
		c, ok := f8e4m3CodeOf[math.Float32bits(v)]
		return c, ok
	}
	c, ok := f4e2m1CodeOf[math.Float32bits(v)]
	return c, ok
}

// BlockScaledFromBinary builds the f cell of a binary value: the stored cell
// (vecblock_binary) as is, or little-endian float32 elements quantized. dim is the declared
// dimension, MaxArrayDimension or 0 when unsized. With a declared dimension the value is a
// cell when its length is the cell size of dim, which is never 4*dim; without one, when its
// header names a block-scaled format and its length is that format's cell size of its
// dimension; a cell of the other format is an error. The returned cell aliases b when b is
// a cell.
func BlockScaledFromBinary(f BlockScaledFormat, dim int, b []byte) ([]byte, error) {
	sized := dim > 0 && dim != MaxArrayDimension
	isCell := false
	if sized {
		isCell = len(b) == BlockScaledCellSize(f, dim)
	} else if len(b) >= BlockScaledHeaderSize && b[0] == blockScaledVersion && b[2] == 0 && b[3] == 0 {
		// a header of either format with its cell length; the other format is an error below
		if hf := BlockScaledFormat(b[1]); hf.valid() {
			d := BlockScaledDim(b)
			isCell = d > 0 && d <= MaxArrayDimension && len(b) == BlockScaledCellSize(hf, d)
		}
	}
	if isCell {
		c, err := ParseBlockScaledCell(b)
		if err != nil {
			return nil, err
		}
		if c.Format != f {
			return nil, moerr.NewInvalidInputNoCtxf("%s cell is not a %s cell", c.Format, f)
		}
		if sized && c.Dim != dim {
			return nil, moerr.NewArrayDefMismatchNoCtx(dim, c.Dim)
		}
		return b, nil
	}
	if sized && len(b) != 4*dim {
		return nil, moerr.NewInvalidInputNoCtxf("%d-byte value is neither a %s(%d) cell (%d bytes) nor %d float32 elements (%d bytes)",
			len(b), f, dim, BlockScaledCellSize(f, dim), dim, 4*dim)
	}
	if len(b)%4 != 0 {
		return nil, moerr.NewInvalidInputNoCtx("vector payload is not aligned to its element size")
	}
	if len(b)/4 > MaxArrayDimension {
		return nil, moerr.NewInvalidInputNoCtx("vector dimension exceeds maximum dimension")
	}
	return AppendBlockScaled(nil, f, BytesToArray[float32](b))
}
