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

package function

import "context"

type legacyJSONBindingContextKey struct{}
type jsonBindingEra uint8

const (
	currentJSONBinding jsonBindingEra = iota
	preInsertionFixJSONBinding
	pre30806JSONBinding
)

// WithLegacyJSONBinding reconstructs the pre-#30806 JSON semantics only while
// verifying complete persisted expression trees for DUMP/LOAD. It must not be
// used by ordinary SQL or new DDL, nor escape the verifier's private process.
func WithLegacyJSONBinding(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyJSONBindingContextKey{}, pre30806JSONBinding)
}

// WithLegacyJSONInsertion replays the intermediate DUMP/LOAD era. It keeps
// the #30806 JSON_LENGTH and JSON null results for the entire expression.
func WithLegacyJSONInsertion(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyJSONBindingContextKey{}, preInsertionFixJSONBinding)
}

func jsonBinding(ctx context.Context) jsonBindingEra {
	era, _ := ctx.Value(legacyJSONBindingContextKey{}).(jsonBindingEra)
	return era
}
