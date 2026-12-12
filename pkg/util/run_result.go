// Copyright 2023 Matrix Origin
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

package util

type RunResult struct {
	AffectRows uint64
	// CreatedTable is set only for a new persistent table. A successful
	// CREATE TABLE IF NOT EXISTS can leave it nil, regardless of row count.
	CreatedTable *CreatedTable
}

type CreatedTable struct {
	Database string
	Name     string
}
