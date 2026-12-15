// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package mysql

import (
	"context"
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/util"
)

// ParseLimits is opt-in; ordinary SQL parsing keeps its existing limits.
// Work includes scanner lookahead and character visits, not just input length.
type ParseLimits struct{ Input, Tokens, Work int }
type parseLimitsKey struct{}
type parseControl struct {
	ctx          context.Context
	limits       ParseLimits
	work, tokens int
}
type parseAbort struct {
	control *parseControl
	err     error
}

var ErrParseLimit error = moerr.NewResourceExhaustedf(context.Background(), "SQL parse resource limit exceeded")

func WithParseLimits(ctx context.Context, limits ParseLimits) context.Context {
	return context.WithValue(ctx, parseLimitsKey{}, limits)
}
func (s *Scanner) scanCheckpoint() {
	c := s.parseControl
	if c == nil {
		return
	}
	c.work++
	if c.work > c.limits.Work {
		panic(parseAbort{c, ErrParseLimit})
	}
	if c.work&1023 == 0 {
		if err := context.Cause(c.ctx); err != nil {
			panic(parseAbort{c, err})
		}
	}
}
func (c *parseControl) token() {
	if c == nil {
		return
	}
	if err := context.Cause(c.ctx); err != nil {
		panic(parseAbort{c, err})
	}
	c.tokens++
	if c.tokens > c.limits.Tokens {
		panic(parseAbort{c, ErrParseLimit})
	}
}
func signedIntegral(lexer yyLexer, value any) (int64, bool) {
	result, message := util.GetInt64(value)
	if message != "" {
		lexer.Error(message)
		return 0, false
	}
	return result, true
}

// Type parameters are nonnegative INTEGRAL tokens stored in int32 AST fields.
// Check before narrowing so oversized widths and scales cannot become defaults.
func typeLengthIntegral(lexer yyLexer, value any) (int32, bool) {
	result, ok := signedIntegral(lexer, value)
	if !ok {
		return 0, false
	}
	if result > math.MaxInt32 {
		lexer.Error("value is out of range int32")
		return 0, false
	}
	return int32(result), true
}

// valueIndexFromFloatToken reads k from f(x).k, which the scanner hands over
// as the FLOAT token ".k". Only a dot followed by digits is a value index.
func valueIndexFromFloatToken(lexer yyLexer, text string) (int64, bool) {
	digits, ok := strings.CutPrefix(text, ".")
	if !ok || digits == "" || strings.Trim(digits, "0123456789") != "" {
		lexer.Error("syntax error: a value index is a dot followed by digits")
		return 0, false
	}
	index, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		lexer.Error("value index is out of range")
		return 0, false
	}
	return index, true
}
