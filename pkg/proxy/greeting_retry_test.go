// Copyright 2021 - 2023 Matrix Origin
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

package proxy

import (
	"errors"
	"testing"
)

func TestGreetingRetry(t *testing.T) {
	mismatch := &connectErr{idMismatch: true, cause: errors.New("wrong ID")}
	if !isRetryableErr(mismatch) || isTimeoutErr(mismatch) {
		t.Fatal("wrong error classification")
	}
	var retry greetingRetry
	bad := make(map[string]struct{})
	if retry.reopen(bad) {
		t.Fatal("empty pool retried")
	}
	for _, addr := range []string{"cn1", "cn2"} {
		retry.record(addr, mismatch)
		bad[addr] = struct{}{}
	}
	if !retry.reopen(bad) || len(bad) != 1 {
		t.Fatal("expected exactly one candidate")
	}
	if _, ok := bad["cn2"]; !ok {
		t.Fatal("second CN should remain excluded")
	}
	retry.record("cn1", mismatch)
	bad["cn1"] = struct{}{}
	if retry.reopen(bad) || len(bad) != 2 {
		t.Fatal("persistent mismatch exceeded retry budget")
	}
	for _, other := range []error{newConnectErr(errors.New("wrong ID")), newTimeoutConnectErr(errors.New("timeout"))} {
		var mixed greetingRetry
		mixed.record("cn1", mismatch)
		mixed.record("cn2", other)
		if mixed.reopen(bad) {
			t.Fatal("mixed failures must not retry")
		}
	}
}
