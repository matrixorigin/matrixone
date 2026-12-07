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
	"math"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// ParseJSONValueDocument parses a JSON_VALUE text input with the number
// decoding used by MySQL 8.0. The binary representation is ordinary ByteJson.
func ParseJSONValueDocument(ctx context.Context, data []byte) (ByteJson, error) {
	cancellable := ctx != nil && ctx.Done() != nil
	if cancellable {
		if err := ctx.Err(); err != nil {
			return Null, err
		}
	}
	if len(data) == 0 {
		return Null, moerr.NewJSONValueInvalidDocument(ctx, "The document is empty.", 0)
	}
	p := parser{
		ctx:       ctx,
		src:       data,
		maxDepth:  JSONDocumentMaxNestingDepth,
		jsonValue: true,
	}
	if cancellable && len(data) > jsonParseFastLimit {
		return p.writeBinaryWithCancellation()
	}
	bin, err := p.writeBinary()
	if err == nil && cancellable {
		err = ctx.Err()
	}
	if err != nil {
		return Null, err
	}
	return ByteJson{Type: TpCode(bin[0]), Data: bin[1:]}, nil
}

type jsonValueDouble float64

func isJSONValueInteger(text string) bool {
	if strings.ContainsAny(text, ".eE") {
		return false
	}
	if text[0] == '-' {
		_, err := strconv.ParseInt(text, 10, 64)
		return err == nil
	}
	_, err := strconv.ParseUint(text, 10, 64)
	return err == nil
}

var jsonValuePowersOfTen = func() [309]float64 {
	var powers [309]float64
	for exponent := range powers {
		// The powers must each be rounded directly to double.
		powers[exponent], _ = strconv.ParseFloat("1e"+strconv.Itoa(exponent), 64)
	}
	return powers
}()

// MySQL 8.0 uses RapidJSON's default floating-point decode. Accumulate the
// whole-number part at integer precision up to its signed/unsigned limit,
// extend the significand with fractional digits, then apply the decimal
// scale in double precision. strconv.ParseFloat rounds the full token and
// can produce a different double for the same input. The MySQL 8.0.46
// reference build fuses the multiply-add when extending the double.
func parseJSONValueDouble(text string) (float64, bool) {
	negative := text[0] == '-'
	limit := uint64(math.MaxUint64)
	if negative {
		text = text[1:]
		limit = 1 << 63
	}
	number, expText, found := strings.Cut(text, "e")
	if !found {
		number, expText, _ = strings.Cut(text, "E")
	}
	integer, fraction, _ := strings.Cut(number, ".")

	var mantissa uint64
	i := 0
	for ; i < len(integer); i++ {
		digit := uint64(integer[i] - '0')
		if mantissa > (limit-digit)/10 {
			break
		}
		mantissa = mantissa*10 + digit
	}
	exactInteger := i == len(integer)
	digits := max(i-1, 0)
	value := float64(mantissa)
	for ; i < len(integer); i++ {
		value = math.FMA(value, 10, float64(integer[i]-'0'))
	}

	fractionScale := 0
	if exactInteger && mantissa <= 1<<53-1 {
		for fractionScale < len(fraction) && mantissa <= 1<<53-1 {
			mantissa = mantissa*10 + uint64(fraction[fractionScale]-'0')
			fractionScale++
			if mantissa != 0 {
				digits++
			}
		}
		value = float64(mantissa)
	}
	for fractionScale < len(fraction) && digits < 17 {
		value = math.FMA(value, 10, float64(fraction[fractionScale]-'0'))
		fractionScale++
		if value != 0 {
			digits++
		}
	}

	expNegative := strings.HasPrefix(expText, "-")
	if expNegative || strings.HasPrefix(expText, "+") {
		expText = expText[1:]
	}
	exponent := 0
	// The tokenizer validates syntax. Saturate the exponent without losing
	// the ability to handle many leading zeros in the fractional part.
	expLimit := 308 + fractionScale
	if expNegative {
		expLimit = 616
	}
	for i := range len(expText) {
		digit := int(expText[i] - '0')
		if exponent > (expLimit-digit)/10 {
			if expNegative && !math.IsInf(value, 0) {
				return math.Copysign(0, jsonValueNumberSign(negative)), true
			}
			return 0, false
		}
		exponent = exponent*10 + digit
	}
	if expNegative {
		exponent = -exponent
	}
	scale := exponent - fractionScale
	if scale < -308 {
		value /= jsonValuePowersOfTen[308]
		scale += 308
	}
	switch {
	case scale > 308 || math.IsInf(value, 0):
		return 0, false
	case scale < -308:
		value = 0
	case scale < 0:
		value /= jsonValuePowersOfTen[-scale]
	default:
		value *= jsonValuePowersOfTen[scale]
	}
	return math.Copysign(value, jsonValueNumberSign(negative)), !math.IsInf(value, 0)
}

func jsonValueNumberSign(negative bool) float64 {
	if negative {
		return -1
	}
	return 1
}
