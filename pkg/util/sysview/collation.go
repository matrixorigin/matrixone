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

package sysview

// CollationDefinition is the canonical metadata for a collation identity that
// MatrixOne exposes through SHOW COLLATION and the information schema.
type CollationDefinition struct {
	Name         string
	Charset      string
	ID           int64
	IsDefault    string
	IsCompiled   string
	SortLen      int32
	PadAttribute string
}

// SupportedCollationDefinitions is the single source of truth for the
// supported collation mapping. The information_schema.COLLATIONS table and
// COLLATION_CHARACTER_SET_APPLICABILITY view are populated from every entry;
// the protocol SHOW COLLATION implementation uses the same advertised set.
var SupportedCollationDefinitions = []CollationDefinition{
	{Name: "utf8_general_ci", Charset: "utf8", ID: 33, IsDefault: "", IsCompiled: "Yes", SortLen: 1, PadAttribute: "PAD SPACE"},
	{Name: "binary", Charset: "binary", ID: 63, IsDefault: "YES", IsCompiled: "Yes", SortLen: 1, PadAttribute: "NO PAD"},
	{Name: "utf8_unicode_ci", Charset: "utf8", ID: 192, IsDefault: "", IsCompiled: "Yes", SortLen: 1, PadAttribute: "PAD SPACE"},
	{Name: "utf8_bin", Charset: "utf8", ID: 83, IsDefault: "YES", IsCompiled: "Yes", SortLen: 1, PadAttribute: "NO PAD"},
	{Name: "utf8mb4_general_ci", Charset: "utf8mb4", ID: 45, IsDefault: "", IsCompiled: "Yes", SortLen: 1, PadAttribute: "PAD SPACE"},
	{Name: "utf8mb4_unicode_ci", Charset: "utf8mb4", ID: 224, IsDefault: "", IsCompiled: "Yes", SortLen: 1, PadAttribute: "PAD SPACE"},
	{Name: "utf8mb4_bin", Charset: "utf8mb4", ID: 46, IsDefault: "YES", IsCompiled: "Yes", SortLen: 1, PadAttribute: "NO PAD"},
	{Name: "utf8mb4_0900_bin", Charset: "utf8mb4", ID: 309, IsDefault: "", IsCompiled: "Yes", SortLen: 1, PadAttribute: "NO PAD"},
	{Name: "utf8mb4_0900_ai_ci", Charset: "utf8mb4", ID: 255, IsDefault: "", IsCompiled: "Yes", SortLen: 0, PadAttribute: "NO PAD"},
	{Name: "utf8mb4_de_pb_0900_ai_ci", Charset: "utf8mb4", ID: 256, IsDefault: "", IsCompiled: "Yes", SortLen: 0, PadAttribute: "NO PAD"},
	{Name: "utf8mb4_is_0900_ai_ci", Charset: "utf8mb4", ID: 257, IsDefault: "", IsCompiled: "Yes", SortLen: 0, PadAttribute: "NO PAD"},
	{Name: "utf8mb4_lv_0900_ai_ci", Charset: "utf8mb4", ID: 258, IsDefault: "", IsCompiled: "Yes", SortLen: 0, PadAttribute: "NO PAD"},
}
