// Copyright 2021 - 2022 Matrix Origin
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

// The plan's internal properties carry the enforcement exception list
// between the binder and the catalog. SQL table options use Defs instead.
// Keep every bound CheckDef, in declaration order, for DDL reconstruction.
const notEnforcedCheck = "mo_check_not_enforced"

// CheckEnforced takes the canonical name from CheckDef, including its case.
// An absent property is the historical, enforced state.
func (t *TableDef) CheckEnforced(name string) bool {
	for _, p := range t.Props {
		if p.GetKey() == notEnforcedCheck && p.Value == name {
			return false
		}
	}
	return true
}

func (t *TableDef) SetCheckEnforced(name string, enforced bool) {
	for i, p := range t.Props {
		if p.GetKey() == notEnforcedCheck && p.Value == name {
			if enforced {
				t.Props = append(t.Props[:i], t.Props[i+1:]...)
			}
			return
		}
	}
	if !enforced {
		t.Props = append(t.Props, &PropertyDef{Key: notEnforcedCheck, Value: name})
	}
}

func (t *TableDef) NotEnforcedChecks() []string {
	var names []string
	for _, p := range t.Props {
		if p.GetKey() == notEnforcedCheck {
			names = append(names, p.Value)
		}
	}
	return names
}

// EnforcedChecks returns the predicates for candidate row validation.
// The usual all-enforced case does not allocate or copy any definitions.
func (t *TableDef) EnforcedChecks() []*CheckDef {
	if len(t.Props) == 0 {
		return t.Checks
	}
	checks := make([]*CheckDef, 0, len(t.Checks))
	for _, check := range t.Checks {
		if check == nil || t.CheckEnforced(check.Name) {
			checks = append(checks, check)
		}
	}
	return checks
}
