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

package jsonschema

// ValidationError describes the first JSON Schema violation observed during
// validation. All string fields are independently owned (no aliases to inputs).
type ValidationError struct {
	Keyword          string
	SchemaLocation   string
	DocumentLocation string
}

// Reason formats the MySQL 8.0.45 JSON_SCHEMA_VALIDATION_REPORT reason message:
// "The JSON document location '<doc>' failed requirement '<kw>' at JSON Schema location '<sch>'"
func (e *ValidationError) Reason() string {
	if e == nil {
		return ""
	}
	return "The JSON document location '" + e.DocumentLocation +
		"' failed requirement '" + e.Keyword +
		"' at JSON Schema location '" + e.SchemaLocation + "'"
}

// ValidationResult is the outcome of validating one JSON document against a
// compiled schema. Valid is true iff Err == nil.
type ValidationResult struct {
	Valid bool
	Err   *ValidationError
}
