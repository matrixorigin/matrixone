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

import "testing"

func TestDocumentedCDCFrequency(t *testing.T) {
	for _, tc := range []struct {
		value string
		hours int64
	}{
		{"100ms", 1},
		{"200ms", 1},
		{"1m", 1},
		{"10ms", 1},
		{"60000ms", 1},
		{"61m", 2},
	} {
		t.Run(tc.value, func(t *testing.T) {
			if !IsValidFrequency(tc.value) {
				t.Errorf("CREATE CDC frequency %q rejected", tc.value)
			}
			if got := FrequencyHours(tc.value); got != tc.hours {
				t.Errorf("PITR frequency hours = %d, want %d", got, tc.hours)
			}
		})
	}
}

func TestInvalidMillisecondFrequency(t *testing.T) {
	for _, value := range []string{"0ms", "9ms", "010ms", "-10ms", "10.5ms", "10mms", "60001ms"} {
		if IsValidFrequency(value) {
			t.Errorf("unexpectedly accepted CDC frequency %q", value)
		}
	}
}
