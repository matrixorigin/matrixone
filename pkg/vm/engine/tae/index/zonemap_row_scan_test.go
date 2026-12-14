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

package index

import (
	"bytes"
	"math/big"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

func TestScalarZoneMapVarbinaryAgainstRowScan(t *testing.T) {
	const seed = 34490
	random := rand.New(rand.NewPCG(seed, 1))
	typ := types.T_varbinary.ToType()
	for _, prefixLen := range []int{29, 30, 31} {
		for block := range 16 {
			prefix := make([]byte, prefixLen)
			for i := range prefix {
				switch block {
				case 0:
					prefix[i] = 0xff
				case 1:
					prefix[i] = 0
				default:
					prefix[i] = byte(random.Uint32())
				}
			}
			middle := byte(1 + random.Uint32N(254))
			rows := [][]byte{
				prefix,
				append(bytes.Clone(prefix), 0x00),
				append(bytes.Clone(prefix), middle, 0x00),
				append(bytes.Clone(prefix), 0xff, 0xff),
			}
			random.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
			zm := NewZM(typ.Oid, 0)
			for _, row := range rows {
				UpdateZM(zm, row)
			}
			for _, row := range rows {
				// A proper prefix sorts before the value and appending a byte
				// sorts after it. Both probes use the complete stored bytes.
				probes := [][]byte{row[:len(row)-1], row, append(bytes.Clone(row), 0)}
				if last := row[len(row)-1]; last > 0 {
					probes = append(probes, append(bytes.Clone(row[:len(row)-1]), last-1))
				}
				if last := row[len(row)-1]; last < 0xff {
					probes = append(probes, append(bytes.Clone(row[:len(row)-1]), last+1))
				}
				for _, bound := range probes {
					checkScalarZoneMapRowScan(t, zm, typ, typ, bound, rows, bound,
						bytes.Compare, nil, seed)
				}
			}
		}
	}
}

func TestScalarZoneMapDecimal64AgainstRowScan(t *testing.T) {
	const seed = 34490
	random := rand.New(rand.NewPCG(seed, 2))
	for _, columnScale := range []int32{0, 1, 2, 6, 16} {
		colFactor := decimalScanScaleFactor(columnScale)
		columnType := types.New(types.T_decimal64, 18, columnScale)
		for block := range 8 {
			anchor := (1 + int64(block)) * colFactor
			rows := []int64{-anchor - 1, -anchor, 0, anchor, anchor + 1}
			// Scales >= 1 share exactly representable values such as
			// 1.2/1.20 while the adjacent coefficients test finer units.
			if columnScale > 0 {
				rows = append(rows, 12*(colFactor/10), -12*(colFactor/10))
			}
			rows = append(rows, random.Int64N(1_000_000_000_000)-500_000_000_000)
			random.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
			zm := NewZM(columnType.Oid, columnScale)
			for _, row := range rows {
				UpdateZM(zm, types.EncodeInt64(&row))
			}
			for _, literalScale := range []int32{0, 1, 2, 6, 16} {
				litFactor := decimalScanScaleFactor(literalScale)
				literalType := types.New(types.T_decimal64, 18, literalScale)
				litAnchor := (1 + int64(block)) * litFactor
				probes := []int64{-litAnchor - 1, -litAnchor, -litAnchor + 1, -1, 0, 1, litAnchor - 1, litAnchor, litAnchor + 1}
				if literalScale > 0 {
					probes = append(probes, 12*(litFactor/10), -12*(litFactor/10))
				}
				if columnScale == literalScale {
					probes = append(probes, rows...)
				}
				compare := func(row, literal int64) int {
					return compareDecimalScanCoefficients(row, literal, colFactor, litFactor)
				}
				for _, bound := range probes {
					checkScalarZoneMapRowScan(t, zm, columnType, literalType, types.EncodeInt64(&bound),
						rows, bound, compare, nil, seed)
				}
			}
		}
	}
}

func TestScalarZoneMapRowScanExactExclusion(t *testing.T) {
	// Each fixture has exact endpoints. The low and high probes are outside
	// the whole interval, so there is no uncertainty about their exclusion.
	binary := types.T_varbinary.ToType()
	binaryRows := [][]byte{{0x00, 0x01}, {0xff, 0x00}}
	binaryZM := NewZM(binary.Oid, 0)
	for _, row := range binaryRows {
		UpdateZM(binaryZM, row)
	}

	decimal := types.New(types.T_decimal64, 18, 2)
	literalType := types.New(types.T_decimal64, 18, 1)
	decimalRows := []int64{-120, 120}
	decimalZM := NewZM(decimal.Oid, decimal.Scale)
	for _, row := range decimalRows {
		UpdateZM(decimalZM, types.EncodeInt64(&row))
	}
	for _, tc := range []struct {
		name     string
		binary   []byte
		decimal  int64
		excluded []types.ComparisonOp
	}{
		{"below", []byte{0x00}, -13, []types.ComparisonOp{types.ComparisonEqual, types.ComparisonLess, types.ComparisonLessEqual}},
		{"at lower", binaryRows[0], -12, []types.ComparisonOp{types.ComparisonLess}},
		{"at upper", binaryRows[1], 12, []types.ComparisonOp{types.ComparisonGreater}},
		{"above", []byte{0xff, 0x01}, 13, []types.ComparisonOp{types.ComparisonEqual, types.ComparisonGreater, types.ComparisonGreaterEqual}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkScalarZoneMapRowScan(t, binaryZM, binary, binary, tc.binary, binaryRows,
				tc.binary, bytes.Compare, tc.excluded, 0)
			checkScalarZoneMapRowScan(t, decimalZM, decimal, literalType, types.EncodeInt64(&tc.decimal),
				decimalRows, tc.decimal, func(row, literal int64) int {
					return compareDecimalScanCoefficients(row, literal, 100, 10)
				}, tc.excluded, 0)
		})
	}
}

func decimalScanScaleFactor(scale int32) int64 {
	factor := int64(1)
	for range scale {
		factor *= 10
	}
	return factor
}

// Compare row/columnFactor to literal/literalFactor without rounding or
// overflowing int64 when a large coefficient meets a fine scale.
func compareDecimalScanCoefficients(row, literal, columnFactor, literalFactor int64) int {
	left := new(big.Int).Mul(big.NewInt(row), big.NewInt(literalFactor))
	right := new(big.Int).Mul(big.NewInt(literal), big.NewInt(columnFactor))
	return left.Cmp(right)
}

func checkScalarZoneMapRowScan[T any](
	t *testing.T, zm ZM, columnType, literalType types.Type, encoded []byte, rows []T,
	literal T, compare func(T, T) int, exactExclusions []types.ComparisonOp, seed uint64,
) {
	t.Helper()
	var equal, less, greater bool
	for _, row := range rows {
		order := compare(row, literal)
		equal = equal || order == 0
		less = less || order < 0
		greater = greater || order > 0
	}
	for _, predicate := range []struct {
		op     types.ComparisonOp
		hasRow bool
	}{
		{types.ComparisonEqual, equal},
		{types.ComparisonLess, less},
		{types.ComparisonLessEqual, less || equal},
		{types.ComparisonGreater, greater},
		{types.ComparisonGreaterEqual, greater || equal},
	} {
		match, _, ok := MakeScalarZoneMapMatcher(columnType, encoded, literalType, 0, nil, predicate.op)
		if !ok {
			t.Fatalf("unsupported matcher: type=%v seed=%d rows=%v literal=%v columnScale=%d literalScale=%d op=%s",
				columnType.Oid, seed, rows, literal, columnType.Scale, literalType.Scale, predicate.op)
		}
		got := match(zm)
		if predicate.hasRow && !got.MayMatch() {
			t.Fatalf("pruned matching block: type=%v seed=%d rows=%v literal=%v columnScale=%d literalScale=%d op=%s",
				columnType.Oid, seed, rows, literal, columnType.Scale, literalType.Scale, predicate.op)
		}
		if slices.Contains(exactExclusions, predicate.op) && (predicate.hasRow || !got.Excludes()) {
			t.Fatalf("failed exact exclusion: type=%v seed=%d rows=%v literal=%v columnScale=%d literalScale=%d op=%s rowExists=%t match=%+v",
				columnType.Oid, seed, rows, literal, columnType.Scale, literalType.Scale, predicate.op, predicate.hasRow, got)
		}
	}
}
