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

const (
	moEnumCastIndexToValueFun      = "cast_index_to_value"
	moEnumDisplayToIndexFun        = "_enum_display_to_index"
	moEnumCastValueToIndexFun      = "cast_value_to_index"
	moEnumCastIndexValueToIndexFun = "cast_index_value_to_index"

	moSetCastIndexToValueFun      = "cast_index_to_set_value"
	moSetCastValueToIndexFun      = "cast_set_value_to_index"
	moSetCastIndexValueToIndexFun = "cast_set_index_value_to_index"

	moGeometryCastToSubtypeFun = "cast_geometry_to_subtype"
	moJsonCastToArrayFun       = "cast_json_to_array"
)
