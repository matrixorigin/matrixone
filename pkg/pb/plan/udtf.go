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

// UdtfFunctionName is the table function a callback table function's call
// runs as; its param is a UdtfDefinition.
const UdtfFunctionName = "__mo_udtf"

// DisplayName is the name of the table function a plan shows: for a
// callback table function, its own.
func (m *TableFunction) DisplayName() string {
	if m.GetName() != UdtfFunctionName {
		return m.GetName()
	}
	var def UdtfDefinition
	if def.Unmarshal(m.Param) != nil || def.Name == "" {
		return m.Name
	}
	return def.Name
}
