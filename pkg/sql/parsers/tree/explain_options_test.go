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

package tree

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// MakeExplainStmt chooses the statement kind from options whose value enables
// an execution mode (present-but-FALSE must stay a plain EXPLAIN) and carries
// the normalized FORMAT value so later validation sees "text"/"json".
func TestMakeExplainStmtRoutesEnabledModesAndFormat(t *testing.T) {
	const (
		plain   = "explain"
		analyze = "analyze"
		phyplan = "phyplan"
	)
	opt := MakeOptionElem
	for _, tc := range []struct {
		name    string
		options []OptionElem
		kind    string
		format  string
	}{
		{name: "no options is a text explain", kind: plain, format: "text"},
		{name: "format json", options: []OptionElem{opt(FormatOption, "json")}, kind: plain, format: "json"},
		{name: "quoted mixed-case option name and value", options: []OptionElem{opt("FORMAT", " 'Json' ")}, kind: plain, format: "json"},
		{name: "double-quoted text format", options: []OptionElem{opt(FormatOption, `"TEXT"`)}, kind: plain, format: "text"},
		{name: "unknown format is lowercased for later validation", options: []OptionElem{opt(FormatOption, "DOT")}, kind: plain, format: "dot"},
		{name: "empty first format value defaults to text", options: []OptionElem{opt(FormatOption, "''"), opt(FormatOption, "json")}, kind: plain, format: "text"},
		{name: "non-format options do not set the format", options: []OptionElem{opt(VerboseOption, "json")}, kind: plain, format: "text"},
		{name: "analyze without value enables analyze", options: []OptionElem{opt(AnalyzeOption, "NULL")}, kind: analyze, format: "text"},
		{name: "analyze true keeps json format", options: []OptionElem{opt(AnalyzeOption, "true"), opt(FormatOption, "json")}, kind: analyze, format: "json"},
		{name: "analyze false stays a plain explain", options: []OptionElem{opt(AnalyzeOption, "FALSE"), opt(FormatOption, "json")}, kind: plain, format: "json"},
		{name: "the first analyze option decides", options: []OptionElem{opt(AnalyzeOption, "false"), opt(AnalyzeOption, "true")}, kind: plain, format: "text"},
		{name: "quoted phyplan true", options: []OptionElem{opt(PhyPlanOption, "'TRUE'")}, kind: phyplan, format: "text"},
		{name: "phyplan wins over analyze", options: []OptionElem{opt(AnalyzeOption, "TRUE"), opt(PhyPlanOption, "NULL")}, kind: phyplan, format: "text"},
		{name: "phyplan false falls through to analyze", options: []OptionElem{opt(PhyPlanOption, "false"), opt(AnalyzeOption, "true")}, kind: analyze, format: "text"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := &Select{}
			var (
				kind string
				impl explainImpl
			)
			switch stmt := MakeExplainStmt(inner, tc.options).(type) {
			case *ExplainStmt:
				kind, impl = plain, stmt.explainImpl
			case *ExplainAnalyze:
				kind, impl = analyze, stmt.explainImpl
			case *ExplainPhyPlan:
				kind, impl = phyplan, stmt.explainImpl
			default:
				t.Fatalf("unexpected explain statement %T", stmt)
			}
			require.Equal(t, tc.kind, kind)
			require.Equal(t, tc.format, impl.Format)
			require.Same(t, inner, impl.Statement)
			require.Equal(t, tc.options, impl.Options, "the original option list is preserved for validation")
		})
	}
}
