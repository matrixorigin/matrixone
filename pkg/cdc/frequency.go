// Copyright 2024 Matrix Origin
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

package cdc

import (
	"strconv"
	"strings"
	"time"
)

// splitFrequency parses the integer and unit separately so that PITR retention
// can be computed in whole hours without converting large intervals to nanoseconds.
func splitFrequency(freq string) (int64, time.Duration) {
	var unit time.Duration
	var digits string
	switch {
	case strings.HasSuffix(freq, "ms"):
		digits, unit = strings.TrimSuffix(freq, "ms"), time.Millisecond
	case strings.HasSuffix(freq, "m"):
		digits, unit = strings.TrimSuffix(freq, "m"), time.Minute
	case strings.HasSuffix(freq, "h"):
		digits, unit = strings.TrimSuffix(freq, "h"), time.Hour
	default:
		return 0, 0
	}
	if digits == "" || digits[0] < '1' || digits[0] > '9' {
		return 0, 0
	}
	n, err := strconv.ParseInt(digits, 10, 64)
	if err != nil || n > 10000000 || (unit == time.Millisecond && (n < 10 || n > 60000)) {
		return 0, 0
	}
	return n, unit
}

// IsValidFrequency reports whether freq is a supported CDC polling interval.
func IsValidFrequency(freq string) bool {
	_, unit := splitFrequency(freq)
	return unit != 0
}

// FrequencyHours rounds a CDC frequency up to whole hours for PITR retention.
func FrequencyHours(freq string) int64 {
	n, unit := splitFrequency(freq)
	if unit == 0 {
		return 0
	}
	perHour := int64(time.Hour / unit)
	return (n + perHour - 1) / perHour
}

// ParseFrequencyToDuration converts the configured frequency to a polling interval.
func ParseFrequencyToDuration(freq string) time.Duration {
	n, unit := splitFrequency(freq)
	return time.Duration(n) * unit
}
