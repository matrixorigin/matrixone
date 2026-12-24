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

package format

import (
	"bytes"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat/unicode"
)

// GetNumberFormatLegacy is reserved for persisted FORMAT slots 0 and 1.
// v4.2.9 locale lookup was case sensitive and used groups of three even
// for Indian locales. Unknown locales fell back to en_US.
func GetNumberFormatLegacy(number, scale, locale string) (string, error) {
	render := localeToFormatFunction[locale]
	if render == nil {
		render = formatENUSWithMode
	}
	return render(number, scale, formatReleased)
}

// Reproduce the released text algorithm, including scale-zero truncation.
// Previously materialized keys must compare equal after a subsequent write.
// Never reproduce the old out-of-bounds reads or unbounded scale allocation.
func formatLegacy(number, scale string, comma, point []byte) (string, error) {
	end := 0
	for end < len(scale) && scale[end] >= '0' && scale[end] <= '9' {
		end++
	}
	decimals := 0
	if end > 0 {
		n, err := strconv.ParseUint(scale[:end], 10, 64)
		if err != nil || n > types.MaxVarcharLen {
			return "", moerr.NewInvalidArgNoCtx("FORMAT scale", scale)
		}
		decimals = int(n)
	}
	negative := len(number) > 0 && number[0] == '-'
	if negative {
		number = number[1:]
	}
	if strings.HasPrefix(number, ".") {
		number = "0" + number
	}
	if len(number) == 0 || number[0] < '0' || number[0] > '9' {
		if decimals == 0 {
			return "0", nil
		}
		return "0." + strings.Repeat("0", decimals), nil
	}
	if strings.ContainsAny(number, "eE") {
		value, err := strconv.ParseFloat(number, 64)
		if err != nil {
			return "", err
		}
		number = strconv.FormatFloat(value, 'f', -1, 64)
	}
	for i, ch := range number {
		if unicode.IsDigit(ch) || (ch == '.' && (i == 1 || number[1] != '.')) {
			continue
		}
		number = number[:i]
		break
	}
	integer, fraction, _ := strings.Cut(number, ".")
	if strings.Contains(fraction, ".") {
		fraction = ""
	}
	if decimals > 0 && len(fraction) > decimals && fraction[decimals] >= '5' {
		// The old round-up branch reset its buffer (including the sign)
		// and converted the unsigned magnitude through binary64.
		value, err := strconv.ParseFloat(number, 64)
		if err != nil {
			return "", moerr.NewInvalidArgNoCtx("format parser error", number)
		}
		integer, fraction, _ = strings.Cut(strconv.FormatFloat(value, 'f', decimals, 64), ".")
		negative = false
	}
	var out bytes.Buffer
	if negative {
		out.WriteByte('-')
	}
	if len(comma) == 0 {
		out.WriteString(integer)
	} else {
		addGrouped(comma, &out, integer, 3, 3)
	}
	if decimals > 0 {
		out.Write(point)
		out.WriteString(fraction[:min(decimals, len(fraction))])
		if len(fraction) < decimals {
			out.WriteString(strings.Repeat("0", decimals-len(fraction)))
		}
	}
	return out.String(), nil
}
