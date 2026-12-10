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

package plan

import (
	"testing"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"
)

func TestPlanDescriptorMergedContracts(t *testing.T) {
	// The compressed descriptor must agree with both generated Go contracts.
	// Resolving a descriptor-only conflict by choosing either side loses one.
	want := map[string]map[string]int32{
		"Type":             {"numeric_attributes": 14},
		"Function":         {"routine_call": 6},
		"HashMapStats":     {"ranges": 11, "stringRanges": 12},
		"Node":             {"dedup_key_exprs": 95, "mark_existence_only": 96, "unused1": 97, "read_policy": 98, "query_publication_ref": 200},
		"PreInsertUkCtx":   {"key_diagnostic_exprs": 19},
		"Query":            {"correlation": 19, "integer_precision": 20, "execution_dependent_access": 22, "select_lock_references": 21, "local_runtime_filter_domains": 23, "enum_set_result_types": 24, "routine_dependencies": 25, "query_publication_references": 27},
		"Expr":             {"candidate_filter": 27},
		"CreateDatabase":   {"defaults": 5},
		"AlterDatabase":    {"defaults": 3},
		"CreateTable":      {"database_defaults": 18, "ctas_execution_protocol_version": 19},
		"DatabaseDefaults": {"collation_revision": 6},
		"ColDef":           {"result_column_kind": 23, "integer_result_presentation": 24, "enum_set_result_type": 25},
		"LockTarget":       {"no_wait": 18, "skip_locked": 19},
	}
	file := decodePlanDescriptor(t, proto.FileDescriptor("plan.proto"))
	for _, message := range file.GetMessageType() {
		if message.GetName() == "Node" {
			for _, field := range []struct {
				name   string
				number int32
			}{
				{"adaptive_top_fallback_on_empty", 92},
				{"query_publication_output", 99},
			} {
				require.Contains(t, message.GetReservedName(), field.name)
				reserved := false
				for _, span := range message.GetReservedRange() {
					if span.GetStart() <= field.number && field.number < span.GetEnd() {
						reserved = true
						break
					}
				}
				require.True(t, reserved, "Node must reserve former %s tag %d", field.name, field.number)
			}
		}
		if message.GetName() == "Expr" || message.GetName() == "FoldVal" {
			for _, field := range message.GetField() {
				require.NotEqual(t, "temporal_candidate_guard", field.GetName())
			}
		}
		fields, ok := want[message.GetName()]
		if !ok {
			continue
		}
		for _, field := range message.GetField() {
			if number, exists := fields[field.GetName()]; exists {
				require.Equal(t, number, field.GetNumber(), "%s.%s", message.GetName(), field.GetName())
				delete(fields, field.GetName())
			}
		}
		require.Empty(t, fields, "missing fields in %s", message.GetName())
		delete(want, message.GetName())
	}
	require.Empty(t, want, "missing merged message descriptors")
}

func TestNodeReadPolicyAndQueryPublicationWireTags(t *testing.T) {
	var readPolicy Node
	// Field 98 is the upstream uint64 read policy. 528 combines SkipFullFilePreloads and ColumnPrefetch.
	require.NoError(t, readPolicy.Unmarshal([]byte{0x90, 0x06, 0x90, 0x04}))
	require.Equal(t, uint64(528), readPolicy.ReadPolicy)
	require.Zero(t, readPolicy.QueryPublicationRef)

	var publication Node
	// Field 200 is the uint32 query publication reference. Use fixed wire bytes to lock the tag.
	require.NoError(t, publication.Unmarshal([]byte{0xc0, 0x0c, 0x01}))
	require.Equal(t, uint32(1), publication.QueryPublicationRef)
	require.Zero(t, publication.ReadPolicy)
}

func TestMergedQueryMetadataRoundTrip(t *testing.T) {
	original := validIntegerPrecisionQuery()
	original.ExecutionDependentAccess = true
	original.EnumSetResultTypes = []Type{{Id: 66, Enumvalues: "red,blue"}}
	original.LocalRuntimeFilterDomains = []*LocalRuntimeFilterDomain{{
		SourceScanNodeId: 1, SourceColumnName: "id", KeyType: 23,
		Targets: []*LocalRuntimeFilterTarget{{ScanNodeId: 2, ColumnName: "parent_id", ProbeNdv: 10}},
	}}
	original.SelectLockReferences = []*SelectLockReference{{
		ObjectRef: &ObjectRef{SchemaName: "db", ObjName: "locked"},
		ViewPath:  []*ViewStep{{DatabaseName: "db", ViewName: "v"}},
	}}
	original.RoutineDependencies = []*RoutinePlanDependency{{
		FunctionRef: &FunctionRef{FunctionId: 3, Revision: 7},
		Language:    "SQL", NamespaceFingerprint: "namespace",
	}}
	original.QueryPublicationReferences = []*QueryPublicationReference{{
		SubscriptionName: "sub", PublicationName: "pub",
	}}
	original.Nodes = append(original.Nodes, &Node{
		NodeType: Node_TABLE_SCAN, NodeId: int32(len(original.Nodes)), ReadPolicy: 528, QueryPublicationRef: 1,
	})
	encoded, err := original.Marshal()
	require.NoError(t, err)
	require.Len(t, encoded, original.ProtoSize())
	var decoded Query
	require.NoError(t, decoded.Unmarshal(encoded))
	require.Equal(t, original.IntegerPrecision, decoded.IntegerPrecision)
	require.True(t, decoded.ExecutionDependentAccess)
	require.Equal(t, original.LocalRuntimeFilterDomains, decoded.LocalRuntimeFilterDomains)
	require.Equal(t, original.SelectLockReferences, decoded.SelectLockReferences)
	require.Equal(t, original.EnumSetResultTypes, decoded.EnumSetResultTypes)
	require.Equal(t, original.RoutineDependencies, decoded.RoutineDependencies)
	require.Equal(t, original.QueryPublicationReferences, decoded.QueryPublicationReferences)
	require.Equal(t, original.Nodes, decoded.Nodes)
}

func TestMergedCTASResultColumnKindRoundTrip(t *testing.T) {
	for _, kind := range []ResultColumnKind{
		ResultColumnKind_RESULT_COLUMN_KIND_UNKNOWN,
		ResultColumnKind_RESULT_COLUMN_KIND_STORED,
		ResultColumnKind_RESULT_COLUMN_KIND_COMPUTED,
		ResultColumnKind(99), // Preserve a future producer's enum value.
	} {
		t.Run(kind.String(), func(t *testing.T) {
			original := &CreateTable{
				CtasExecutionProtocolVersion: 83,
				TableDef: &TableDef{Cols: []*ColDef{{
					Name: "flag", ResultColumnKind: kind,
					EnumSetResultType: &Type{Id: 66, Enumvalues: "red,blue"},
				}}},
			}
			encoded, err := original.Marshal()
			require.NoError(t, err)
			require.Len(t, encoded, original.ProtoSize())
			var decoded CreateTable
			require.NoError(t, decoded.Unmarshal(encoded))
			require.Equal(t, original.CtasExecutionProtocolVersion, decoded.CtasExecutionProtocolVersion)
			require.Len(t, decoded.GetTableDef().GetCols(), 1)
			require.Equal(t, kind, decoded.TableDef.Cols[0].ResultColumnKind)
			require.Equal(t, original.TableDef.Cols[0].EnumSetResultType, decoded.TableDef.Cols[0].EnumSetResultType)
		})
	}
}

func TestMergedNumericAndTemporalFieldsRoundTrip(t *testing.T) {
	// Physical OID 32 is decimal64; numeric attribute mask 3 is normalized ZEROFILL.
	original := &Query{SelectLockReferences: []*SelectLockReference{{ObjectRef: &ObjectRef{Obj: 123, ObjName: "locked"}}}, ExecutionDependentAccess: true, Nodes: []*Node{{IndexScanInfo: IndexScanInfo{IsIndexScan: true, RequiresCapturedExecution: true}, FilterList: []*Expr{{
		Typ:             Type{Id: 32, Width: 10, Scale: 2, NumericAttributes: 3},
		CandidateFilter: true,
		Expr:            &Expr_Fold{Fold: &FoldVal{IsConst: true, Data: []byte{1}}},
	}}}}}
	encoded, err := original.Marshal()
	require.NoError(t, err)
	require.Len(t, encoded, original.ProtoSize())
	var decoded Query
	require.NoError(t, decoded.Unmarshal(encoded))
	require.Equal(t, original, &decoded)
}
