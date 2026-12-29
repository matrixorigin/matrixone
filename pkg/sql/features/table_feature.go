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
	// Database text defaults are independent of the ENUM/SET server fallback.
	DatabaseBinDefault       = 1 << iota
	DatabaseGeneralCIDefault = 1 << iota
	DatabaseTextDefaults     = DatabaseBinDefault | DatabaseGeneralCIDefault
)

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
