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
		"Type":         {"numeric_attributes": 14},
		"Function":     {"routine_call": 6},
		"HashMapStats": {"ranges": 11, "stringRanges": 12},
		"Node": {
			"dedup_key_exprs": 95, "mark_existence_only": 96, "unused1": 97, "read_policy": 98,
			"statement_shared_cte": 99, "invocation_shared_cte": 100, "query_publication_ref": 200,
		},
		"PreInsertUkCtx": {"key_diagnostic_exprs": 19},
		"Query": {
			"correlation": 19, "integer_precision": 20, "select_lock_references": 21,
			"execution_dependent_access": 22, "local_runtime_filter_domains": 23,
			"enum_set_result_types": 24, "routine_dependencies": 25, "graph_accesses": 27,
			"has_query_publication_metadata": 28, "query_publication_result_columns": 29,
			"query_publication_references": 30,
		},
		"Expr":             {"candidate_filter": 27},
		"CreateDatabase":   {"defaults": 5},
		"AlterDatabase":    {"defaults": 3},
		"CreateTable":      {"database_defaults": 18, "ctas_execution_protocol_version": 19},
		"DatabaseDefaults": {"collation_revision": 6},
		"ColDef":           {"result_column_kind": 23, "integer_result_presentation": 24, "enum_set_result_type": 25, "multiple_key": 26},
		"LockTarget":       {"no_wait": 18, "skip_locked": 19},
	}
	file := decodePlanDescriptor(t, proto.FileDescriptor("plan.proto"))
	for _, message := range file.GetMessageType() {
		if message.GetName() == "Node" {
			require.Contains(t, message.GetReservedName(), "adaptive_top_fallback_on_empty")
			require.Contains(t, message.GetReservedName(), "query_publication_output")
			reserved := false
			for _, span := range message.GetReservedRange() {
				if span.GetStart() <= 92 && 92 < span.GetEnd() {
					reserved = true
					break
				}
			}
			require.True(t, reserved, "Node must reserve former adaptive_top_fallback_on_empty tag 92")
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

func TestNodeMergedWireTags(t *testing.T) {
	for _, tc := range []struct {
		name string
		wire []byte
		want Node
	}{
		// Read policy 528 combines SkipFullFilePreloads and ColumnPrefetch.
		{"read_policy_98", []byte{0x90, 0x06, 0x90, 0x04}, Node{ReadPolicy: 528}},
		{"statement_shared_cte_99", []byte{0x98, 0x06, 0x01}, Node{StatementSharedCte: true}},
		{"invocation_shared_cte_100", []byte{0xa0, 0x06, 0x01}, Node{InvocationSharedCte: true}},
		{"query_publication_ref_200", []byte{0xc0, 0x0c, 0x01}, Node{QueryPublicationRef: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var decoded Node
			require.NoError(t, decoded.Unmarshal(tc.wire))
			require.Equal(t, tc.want, decoded)
		})
	}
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
	original.GraphAccesses = []*GraphAccess{{
		DatabaseName: "db", RelationName: "graph",
		ViewPath: []*ViewStep{{DatabaseName: "db", ViewName: "v"}},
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
	require.Equal(t, original.GraphAccesses, decoded.GraphAccesses)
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
