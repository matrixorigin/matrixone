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

package plan

import (
	"unicode"

	"github.com/matrixorigin/matrixone/pkg/container/types"
)

// From old function code, and they were only used by plan.

const (
	// MaxFsp is the maximum digit of fractional seconds part.
	MaxFsp = 6
)

func ExtractToDateReturnType(format string) (tp types.T, fsp int) {
	isTime, isDate := getTimeFormatType(format)
	if isTime && !isDate {
		tp = types.T_time
	} else if !isTime && isDate {
		tp = types.T_date
	} else {
		tp = types.T_datetime
	}
	if containsMicrosecondFormat(format) {
		fsp = MaxFsp
	}
	return tp, fsp
}

// The third STR_TO_DATE argument is an internal return-type marker, not a
// SQL argument. Released plans stored a typed NULL there. A newly bound plan
// uses a typed zero to opt into weekday/week parsing without changing either
// the persisted overload identity or the legacy interpretation of NULLs.
func makeStrToDateResultMarker(t types.T, scale int32) *Expr {
	marker := makePlan2DateConstNullExpr(t)
	marker.Typ.Scale = scale
	switch t {
	case types.T_date:
		marker.Expr = makePlan2DateConstExpr(0)
	case types.T_time:
		marker.Expr = makePlan2TimeConstExpr(0)
	case types.T_datetime:
		marker.Expr = makePlan2DateTimeConstExpr(0)
	}
	return marker
}

func containsMicrosecondFormat(format string) bool {
	format = trimWhiteSpace(format)
	var token string
	var succ bool
	for {
		token, format, succ = nextFormatToken(format)
		if len(token) == 0 || !succ {
			return false
		}
		if token == "%f" {
			return true
		}
	}
}

// getTimeFormatType checks the type(Time, Date or Datetime) of a format string.
func getTimeFormatType(format string) (isTime, isDate bool) {
	format = trimWhiteSpace(format)
	var token string
	var succ bool
	for {
		token, format, succ = nextFormatToken(format)
		if len(token) == 0 {
			break
		}
		if !succ {
			isTime, isDate = false, false
			break
		}
		if len(token) >= 2 && token[0] == '%' {
			switch token[1] {
			case 'h', 'H', 'i', 'I', 's', 'S', 'k', 'l', 'f', 'r', 'T':
				isTime = true
			case 'y', 'Y', 'm', 'M', 'c', 'b', 'D', 'd', 'e', 'j', 'a', 'W', 'w', 'U', 'u', 'V', 'v', 'X', 'x':
				isDate = true
			}
		}
		if isTime && isDate {
			break
		}
	}
	return
}

func trimWhiteSpace(input string) string {
	for i, c := range input {
		if !unicode.IsSpace(c) {
			return input[i:]
		}
	}
	return ""
}

func nextFormatToken(format string) (token string, remain string, success bool) {
	if len(format) == 0 {
		return "", "", true
	}

	// Just one character.
	if len(format) == 1 {
		if format[0] == '%' {
			return "", "", false
		}
		return format, "", true
	}

	// More than one character.
	if format[0] == '%' {
		return format[:2], format[2:], true
	}

	return format[:1], format[1:], true
}
