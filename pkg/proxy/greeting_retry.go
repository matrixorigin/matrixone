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

// greetingRetry is local to a single new login. Give the first CN (which
// has had the longest to recover) one fresh dial after exhausting the pool.
// A failed dial, timeout or any other error rules out this extra attempt.
type greetingRetry struct {
	first    string
	disabled bool
}

func (r *greetingRetry) record(addr string, err error) {
	if ce, ok := err.(*connectErr); !ok || !ce.idMismatch {
		r.disabled = true
	} else if r.first == "" {
		r.first = addr
	}
}

func (r *greetingRetry) reopen(excluded map[string]struct{}) bool {
	if r.disabled || r.first == "" {
		return false
	}
	r.disabled = true
	delete(excluded, r.first)
	return true
}
