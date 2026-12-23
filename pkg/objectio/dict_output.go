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

package objectio

import "context"

type dictOutputKey struct{}

// WithDictOutput marks the reads made under ctx to keep dictionary-coded
// columns coded instead of expanding their rows. Only readers whose
// consumers take DICT vectors natively set it.
func WithDictOutput(ctx context.Context) context.Context {
	return context.WithValue(ctx, dictOutputKey{}, true)
}

// DictOutput reports whether ctx was marked by WithDictOutput.
func DictOutput(ctx context.Context) bool {
	keep, _ := ctx.Value(dictOutputKey{}).(bool)
	return keep
}
