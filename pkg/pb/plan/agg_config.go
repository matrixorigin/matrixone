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

package plan

// ConfigExprs returns the addresses of the expressions in an aggregate's
// configuration, in the order of the call they were bound from, so a walker
// can read or replace them. GROUP_CONCAT's configuration has none.
func (m *AggregateConfig) ConfigExprs() []**Expr {
	switch k := m.GetKind().(type) {
	case *AggregateConfig_Percentile:
		return []**Expr{&k.Percentile.Fraction}
	case *AggregateConfig_QuantileExactWeighted:
		return []**Expr{&k.QuantileExactWeighted.Level}
	case *AggregateConfig_VectorMatmul:
		exprs := []**Expr{&k.VectorMatmul.Topk, &k.VectorMatmul.Queries}
		if k.VectorMatmul.Options != nil {
			exprs = append(exprs, &k.VectorMatmul.Options)
		}
		return exprs
	case *AggregateConfig_Ewm:
		exprs := make([]**Expr, len(k.Ewm.Args))
		for i := range k.Ewm.Args {
			exprs[i] = &k.Ewm.Args[i]
		}
		return exprs
	}
	return nil
}

// ApplyAggregateConfig replaces each configuration expression of fn by what
// apply returns for it.
func ApplyAggregateConfig(fn *Function, apply func(*Expr) (*Expr, error)) error {
	if fn == nil || fn.AggConfig == nil {
		return nil
	}
	for _, p := range fn.AggConfig.ConfigExprs() {
		e, err := apply(*p)
		if err != nil {
			return err
		}
		*p = e
	}
	return nil
}
