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

package plan

import (
	"fmt"
	"math"
	"math/big"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// decimalOracleConv is the statistics' float64 of coefficient c at scale on a column of typ.
func decimalOracleConv(typ types.T, c *big.Int, scale int32) float64 {
	if typ == types.T_decimal64 {
		return types.Decimal64ToFloat64(types.Decimal64(c.Int64()), scale)
	}
	x, _ := bigIntDecimal128(c)
	return types.Decimal128ToFloat64(x, scale)
}

// decimalOracleCandidates returns the smallest and largest coefficients near c whose float64
// is the same as c's, or false when the run is longer than the scan.
func decimalOracleCandidates(typ types.T, c *big.Int, scale int32) (*big.Int, *big.Int, bool) {
	stat := decimalOracleConv(typ, c, scale)
	lo, hi := new(big.Int).Set(c), new(big.Int).Set(c)
	one := big.NewInt(1)
	for i := 0; ; i++ {
		if i > 5000 {
			return nil, nil, false
		}
		n := new(big.Int).Sub(lo, one)
		if decimalOracleConv(typ, n, scale) != stat {
			break
		}
		lo = n
	}
	for i := 0; ; i++ {
		if i > 5000 {
			return nil, nil, false
		}
		n := new(big.Int).Add(hi, one)
		if decimalOracleConv(typ, n, scale) != stat {
			break
		}
		hi = n
	}
	return lo, hi, true
}

// decimalOracleKeeps reports whether coefficient c at data scale sd satisfies "c op L" for
// the literal cl at scale sl.
func decimalOracleKeeps(c *big.Int, sd int32, op string, cl *big.Int, sl int32) bool {
	x := new(big.Int).Mul(c, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(sl)), nil))
	y := new(big.Int).Mul(cl, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(sd)), nil))
	k := x.Cmp(y)
	switch op {
	case ">":
		return k > 0
	case ">=":
		return k >= 0
	case "<":
		return k < 0
	}
	return k <= 0
}

// decimalOracleRescale is literal cl at scale sl on the column grid of scale sd: rounded up
// for a lower bound, down for an upper one.
func decimalOracleRescale(cl *big.Int, sl, sd int32, up bool) *big.Int {
	x := new(big.Int).Mul(cl, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(sd)), nil))
	d := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(sl)), nil)
	q, m := new(big.Int).DivMod(x, d, new(big.Int))
	if up && m.Sign() != 0 {
		q.Add(q, big.NewInt(1))
	}
	return q
}

// TestEstimateDecimalRangeAgainstOracle checks one-sided and BETWEEN decimal ranges against the exact
// answer the statistics allow: for every column scale, literal scale and magnitude, a
// range is estimated empty exactly when no possible value between the possible min and max
// is kept, and full exactly when every one is.
func TestEstimateDecimalRangeAgainstOracle(t *testing.T) {
	r := rand.New(rand.NewSource(decimalOracleSeed()))
	pow := func(n int64) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(n), nil) }
	checked := 0
	for iter := 0; iter < 20000; iter++ {
		typ := types.T_decimal64
		maxScale := 18
		if r.Intn(2) == 0 {
			typ, maxScale = types.T_decimal128, 38
		}
		sd := int32(r.Intn(maxScale + 1))
		// a magnitude where the float64 hides steps half of the time
		var base *big.Int
		switch r.Intn(4) {
		case 0:
			base = big.NewInt(r.Int63n(1_000_000))
		case 1:
			base = new(big.Int).Lsh(big.NewInt(1), uint(53+r.Intn(8)))
		case 2:
			base = new(big.Int).Lsh(big.NewInt(1), uint(62+r.Intn(4)))
		default:
			base = new(big.Int).Mul(big.NewInt(r.Int63n(1000)+1), pow(int64(sd)))
		}
		if typ == types.T_decimal64 && base.BitLen() > 62 {
			continue
		}
		if r.Intn(4) == 0 {
			base.Neg(base)
		}
		m := new(big.Int).Add(base, big.NewInt(int64(r.Intn(40))))
		mx := new(big.Int).Add(m, big.NewInt(int64(r.Intn(3)*r.Intn(60))))
		minStat, maxStat := decimalOracleConv(typ, m, sd), decimalOracleConv(typ, mx, sd)
		if minStat == 0 && maxStat == 0 {
			continue
		}
		minLo, _, ok1 := decimalOracleCandidates(typ, m, sd)
		_, maxHi, ok2 := decimalOracleCandidates(typ, mx, sd)
		if !ok1 || !ok2 {
			continue
		}
		// a literal at its own scale near the min or the max
		sl := int32(r.Intn(maxScale + 1))
		anchor := m
		if r.Intn(2) == 0 {
			anchor = mx
		}
		var cl *big.Int
		if sl >= sd {
			cl = new(big.Int).Mul(anchor, pow(int64(sl-sd)))
		} else {
			cl = new(big.Int).Quo(anchor, pow(int64(sd-sl)))
		}
		cl.Add(cl, big.NewInt(int64(r.Intn(7)-3)))
		litType := typ
		if typ == types.T_decimal64 && !cl.IsInt64() {
			continue
		}
		var lit *planpb.Literal
		if litType == types.T_decimal64 {
			lit = &planpb.Literal{Value: &planpb.Literal_Decimal64Val{Decimal64Val: &planpb.Decimal64{A: cl.Int64()}}}
		} else {
			x, ok := bigIntDecimal128(cl)
			if !ok {
				continue
			}
			lit = &planpb.Literal{Value: &planpb.Literal_Decimal128Val{Decimal128Val: &planpb.Decimal128{A: int64(x.B0_63), B: int64(x.B64_127)}}}
		}
		op := []string{">", ">=", "<", "<=", "between"}[r.Intn(5)]
		// BETWEEN's other end: a literal at a scale of its own, on either side
		sl2 := int32(r.Intn(maxScale + 1))
		cl2 := new(big.Int).Mul(cl, pow(int64(sl2)))
		cl2.Quo(cl2, pow(int64(sl)))
		cl2.Add(cl2, big.NewInt(int64(r.Intn(41)-10)))
		if typ == types.T_decimal64 && !cl2.IsInt64() {
			continue
		}
		col := &planpb.Expr{Typ: planpb.Type{Id: int32(typ), Width: int32(maxScale), Scale: sd},
			Expr: &planpb.Expr_Col{Col: &planpb.ColRef{Name: "d"}}}
		litExpr := &planpb.Expr{Typ: planpb.Type{Id: int32(litType), Width: int32(maxScale), Scale: sl}, Expr: &planpb.Expr_Lit{Lit: lit}}
		args := []*planpb.Expr{col, litExpr}
		if op == "between" {
			var lit2 *planpb.Literal
			if litType == types.T_decimal64 {
				lit2 = &planpb.Literal{Value: &planpb.Literal_Decimal64Val{Decimal64Val: &planpb.Decimal64{A: cl2.Int64()}}}
			} else {
				x, ok := bigIntDecimal128(cl2)
				if !ok {
					continue
				}
				lit2 = &planpb.Literal{Value: &planpb.Literal_Decimal128Val{Decimal128Val: &planpb.Decimal128{A: int64(x.B0_63), B: int64(x.B64_127)}}}
			}
			args = append(args, &planpb.Expr{Typ: planpb.Type{Id: int32(litType), Width: int32(maxScale), Scale: sl2}, Expr: &planpb.Expr_Lit{Lit: lit2}})
		}
		expr := &planpb.Expr{Expr: &planpb.Expr_F{F: &planpb.Function{Func: &planpb.ObjectRef{ObjName: op}, Args: args}}}
		got := calcSelectivityByMinMaxForDecimal(op, minStat, maxStat, expr)

		// kept values between the widest possible min and max: the range is an interval, so
		// checking its ends and the column grid next to the literal is enough
		keeps := func(c *big.Int) bool {
			if op == "between" {
				return decimalOracleKeeps(c, sd, ">=", cl, sl) && decimalOracleKeeps(c, sd, "<=", cl2, sl2)
			}
			return decimalOracleKeeps(c, sd, op, cl, sl)
		}
		full := keeps(minLo) && keeps(maxHi)
		empty := !keeps(minLo) && !keeps(maxHi)
		if op == "between" {
			// the column values the range keeps: [ceil(cl), floor(cl2)] on the column grid
			lo := decimalOracleRescale(cl, sl, sd, true)
			hi := decimalOracleRescale(cl2, sl2, sd, false)
			if lo.Cmp(minLo) < 0 {
				lo = minLo
			}
			if hi.Cmp(maxHi) > 0 {
				hi = maxHi
			}
			empty = lo.Cmp(hi) > 0
		}
		label := fmt.Sprintf("%s(_,%d) min %s max %s (stats %v, %v) d %s %s@%d and %s@%d", typ, sd, m, mx, minStat, maxStat, op, cl, sl, cl2, sl2)
		if full {
			require.Equal(t, 1.0, got, label)
		} else if empty {
			require.Equal(t, 0.00000001, got, label)
		} else {
			require.NotEqual(t, 1.0, got, label)
			require.NotEqual(t, 0.00000001, got, label)
		}
		checked++
	}
	require.Greater(t, checked, 5000)
}

func decimalOracleSeed() int64 {
	if v, err := strconv.ParseInt(os.Getenv("MO_DECIMAL_ORACLE_SEED"), 10, 64); err == nil {
		return v
	}
	return 34577
}

// TestEstimateIntegerRangeAgainstOracle is TestEstimateDecimalRangeAgainstOracle for BIGINT
// and BIGINT UNSIGNED, whose float64 statistics round past 2^53.
func TestEstimateIntegerRangeAgainstOracle(t *testing.T) {
	r := rand.New(rand.NewSource(decimalOracleSeed()))
	checked := 0
	for iter := 0; iter < 20000; iter++ {
		unsigned := r.Intn(2) == 0
		typ := types.T_int64
		if unsigned {
			typ = types.T_uint64
		}
		lim := new(big.Int).SetInt64(math.MaxInt64)
		low := new(big.Int).SetInt64(math.MinInt64)
		if unsigned {
			lim = new(big.Int).SetUint64(math.MaxUint64)
			low = new(big.Int)
		}
		var base *big.Int
		switch r.Intn(3) {
		case 0:
			base = big.NewInt(r.Int63n(1_000_000))
		case 1:
			base = new(big.Int).Lsh(big.NewInt(1), uint(53+r.Intn(10)))
		default:
			base = new(big.Int).Sub(lim, big.NewInt(int64(r.Intn(3000))))
		}
		if !unsigned && r.Intn(4) == 0 {
			base.Neg(base)
		}
		m := new(big.Int).Add(base, big.NewInt(int64(r.Intn(40)-20)))
		mx := new(big.Int).Add(m, big.NewInt(int64(r.Intn(3)*r.Intn(600))))
		inDomain := func(c *big.Int) bool { return c.Cmp(low) >= 0 && c.Cmp(lim) <= 0 }
		if !inDomain(m) || !inDomain(mx) {
			continue
		}
		conv := func(c *big.Int) float64 { f, _ := new(big.Float).SetInt(c).Float64(); return f }
		minStat, maxStat := conv(m), conv(mx)
		if minStat == 0 && maxStat == 0 {
			continue
		}
		// the widest min and max the statistics allow: the domain integers that round to them
		cands := func(c *big.Int) (*big.Int, *big.Int) {
			stat := conv(c)
			lo, hi := new(big.Int).Set(c), new(big.Int).Set(c)
			for n := new(big.Int).Sub(lo, big.NewInt(1)); inDomain(n) && conv(n) == stat; n.Sub(n, big.NewInt(1)) {
				lo.Set(n)
			}
			for n := new(big.Int).Add(hi, big.NewInt(1)); inDomain(n) && conv(n) == stat; n.Add(n, big.NewInt(1)) {
				hi.Set(n)
			}
			return lo, hi
		}
		minLo, _ := cands(m)
		_, maxHi := cands(mx)
		anchor := m
		if r.Intn(2) == 0 {
			anchor = mx
		}
		lit := func(c *big.Int) (*planpb.Literal, bool) {
			if !inDomain(c) {
				return nil, false
			}
			if unsigned {
				return &planpb.Literal{Value: &planpb.Literal_U64Val{U64Val: c.Uint64()}}, true
			}
			return &planpb.Literal{Value: &planpb.Literal_I64Val{I64Val: c.Int64()}}, true
		}
		cl := new(big.Int).Add(anchor, big.NewInt(int64(r.Intn(7)-3)))
		cl2 := new(big.Int).Add(cl, big.NewInt(int64(r.Intn(41)-10)))
		l1, ok1 := lit(cl)
		l2, ok2 := lit(cl2)
		if !ok1 || !ok2 {
			continue
		}
		op := []string{">", ">=", "<", "<=", "between"}[r.Intn(5)]
		vals := []*planpb.Literal{l1}
		if op == "between" {
			vals = append(vals, l2)
		}
		got := calcSelectivityByMinMax(op, minStat, maxStat, typ, vals)
		a, b := new(big.Int).Set(minLo), new(big.Int).Set(maxHi)
		switch op {
		case ">":
			a = bigMax(a, new(big.Int).Add(cl, big.NewInt(1)))
		case ">=":
			a = bigMax(a, cl)
		case "<":
			b = bigMin(b, new(big.Int).Sub(cl, big.NewInt(1)))
		case "<=":
			b = bigMin(b, cl)
		default:
			a, b = bigMax(a, cl), bigMin(b, cl2)
		}
		keeps := func(c *big.Int) bool { return c.Cmp(a) >= 0 && c.Cmp(b) <= 0 }
		full := keeps(minLo) && keeps(maxHi)
		empty := a.Cmp(b) > 0
		label := fmt.Sprintf("%s min %s max %s (stats %v, %v) d %s %s and %s", typ, m, mx, minStat, maxStat, op, cl, cl2)
		switch {
		case full:
			require.Equal(t, 1.0, got, label)
		case empty:
			require.Equal(t, 0.00000001, got, label)
		default:
			require.NotEqual(t, 1.0, got, label)
			require.NotEqual(t, 0.00000001, got, label)
		}
		checked++
	}
	require.Greater(t, checked, 5000)
}

func bigMax(x, y *big.Int) *big.Int {
	if x.Cmp(y) >= 0 {
		return x
	}
	return y
}

func bigMin(x, y *big.Int) *big.Int {
	if x.Cmp(y) <= 0 {
		return x
	}
	return y
}
