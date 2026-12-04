// Copyright 2021-2025 Matrix Origin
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

package features

const (
	Partitioned        = 1 << iota
	IndexTable         = 1 << iota
	Partition          = 1 << iota
	MongoDBExternal    = 1 << iota
	DataStreamExternal = 1 << iota
	ForeignExternal    = 1 << iota
	KafkaExternal      = 1 << iota
	SchemaEvolved      = 1 << iota
	// BranchHistoryLostOnRestore marks a restored table whose old physical
	// lineage and fork evidence were not reattached.
	BranchHistoryLostOnRestore = 1 << iota
	// RestoredTable records that restore installed a new physical identity.
	RestoredTable = 1 << iota
)

// BranchRestoreFlags carry provenance and do not change a table's storage kind.
const BranchRestoreFlags = BranchHistoryLostOnRestore | RestoredTable

func IsPartitioned(f uint64) bool {
	return f&Partitioned != 0
}

func IsIndexTable(f uint64) bool {
	return f&IndexTable != 0
}

func IsPartition(f uint64) bool {
	return f&Partition != 0
}

func IsMongoDBExternal(f uint64) bool {
	return f&MongoDBExternal != 0
}

func IsDataStreamExternal(f uint64) bool {
	return f&DataStreamExternal != 0
}

func IsForeignExternal(f uint64) bool {
	return f&ForeignExternal != 0
}

func IsKafkaExternal(f uint64) bool {
	return f&KafkaExternal != 0
}

func IsSchemaEvolved(f uint64) bool {
	return f&SchemaEvolved != 0
}
