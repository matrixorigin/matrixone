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

package bytejson

import "context"

// The float-to-text formatting era of a catalog-origin folding proof. It is
// carried by the context, so every formatter of the proof agrees.
type legacyFloatFormatKey struct{}

// WithLegacyFloatFormatting marks ctx as a catalog-origin folding proof of
// the legacy float formatting era. It must never be installed on an executing
// or authoring process.
func WithLegacyFloatFormatting(ctx context.Context) context.Context {
	return context.WithValue(ctx, legacyFloatFormatKey{}, true)
}

// LegacyFloatFormatting reports whether ctx is such a proof.
func LegacyFloatFormatting(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	legacy, _ := ctx.Value(legacyFloatFormatKey{}).(bool)
	return legacy
}

// MarshalJSONIn is the JSON text of bj in the formatting era of ctx.
func (bj ByteJson) MarshalJSONIn(ctx context.Context) ([]byte, error) {
	if LegacyFloatFormatting(ctx) {
		return bj.MarshalJSONWithLegacyFloat()
	}
	return bj.MarshalJSON()
}
