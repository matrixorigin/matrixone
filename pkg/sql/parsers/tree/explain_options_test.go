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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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
		{name: "format tree", options: []OptionElem{opt(FormatOption, "TREE")}, kind: plain, format: "tree"},
		{name: "quoted mixed-case tree", options: []OptionElem{opt(FormatOption, "'TrEe'")}, kind: plain, format: "tree"},
		{name: "format traditional", options: []OptionElem{opt(FormatOption, "TRADITIONAL")}, kind: plain, format: "traditional"},
		{name: "quoted mixed-case traditional", options: []OptionElem{opt(FormatOption, `"TrAdItIoNaL"`)}, kind: plain, format: "traditional"},
		{name: "analyze with tree format", options: []OptionElem{opt(AnalyzeOption, "NULL"), opt(FormatOption, "TREE")}, kind: analyze, format: "tree"},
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

func TestParseExplainOptionsUnifiedValidation(t *testing.T) {
	ctx := context.Background()
	opt := MakeOptionElem

	parsed, err := ParseExplainOptions(ctx, nil, "")
	require.NoError(t, err)
	require.Equal(t, "text", parsed.Format)
	require.False(t, parsed.Analyze)
	require.False(t, parsed.Verbose)

	parsed, err = ParseExplainOptions(ctx, []OptionElem{
		opt(AnalyzeOption, "NULL"),
		opt(VerboseOption, "true"),
		opt(FormatOption, "'TREE'"),
	}, "ANALYZE")
	require.NoError(t, err)
	require.Equal(t, "tree", parsed.Format)
	require.True(t, parsed.Analyze)
	require.True(t, parsed.Verbose)

	parsed, err = ParseExplainOptions(ctx, []OptionElem{
		opt(CheckOption, `["Project"]`),
		opt(FormatOption, "text"),
	}, "")
	require.NoError(t, err)
	require.True(t, parsed.HasCheck)
	require.Equal(t, []string{"Project"}, parsed.CheckExpr)

	parsed, err = ParseExplainOptions(ctx, []OptionElem{
		opt(FormatOption, `"traditional"`),
		opt(AnalyzeOption, "false"),
		opt(PhyPlanOption, "false"),
	}, "")
	require.NoError(t, err)
	require.Equal(t, "traditional", parsed.Format)
	require.Equal(t, "traditional", ExplainOptionFormat([]OptionElem{opt(FormatOption, "TRADITIONAL")}))

	for _, tc := range []struct {
		name    string
		options []OptionElem
		mode    string
		code    uint16
		errText string
	}{
		{
			name:    "duplicate option",
			options: []OptionElem{opt(FormatOption, "tree"), opt("FORMAT", "json")},
			code:    moerr.ErrInvalidInput,
			errText: "duplicate explain option",
		},
		{
			name:    "invalid verbose boolean",
			options: []OptionElem{opt(AnalyzeOption, "NULL"), opt(FormatOption, "TREE"), opt(VerboseOption, "invalid")},
			mode:    "ANALYZE",
			code:    moerr.ErrInvalidInput,
			errText: "invalid explain option 'verbose'",
		},
		{
			name:    "invalid analyze boolean",
			options: []OptionElem{opt(AnalyzeOption, "invalid")},
			code:    moerr.ErrInvalidInput,
			errText: "invalid explain option 'analyze'",
		},
		{
			name:    "invalid phyplan boolean",
			options: []OptionElem{opt(PhyPlanOption, "invalid")},
			code:    moerr.ErrInvalidInput,
			errText: "invalid explain option 'phyplan'",
		},
		{
			name:    "bare check without json payload",
			options: []OptionElem{opt(CheckOption, "NULL")},
			code:    moerr.ErrInvalidInput,
			errText: "invalid explain option 'check'",
		},
		{
			name:    "malformed check json",
			options: []OptionElem{opt(CheckOption, "not-json")},
			code:    moerr.ErrInvalidInput,
			errText: "invalid explain option 'check'",
		},
		{
			name:    "unknown option name",
			options: []OptionElem{opt("bogus", "true")},
			code:    moerr.ErrInvalidInput,
			errText: "invalid explain option 'bogus'",
		},
		{
			name:    "unsupported dot format",
			options: []OptionElem{opt(FormatOption, "dot")},
			code:    moerr.ErrNotSupported,
			errText: "Unsupport explain format",
		},
		{
			name:    "unknown format value",
			options: []OptionElem{opt(FormatOption, "xml")},
			code:    moerr.ErrInvalidInput,
			errText: "invalid explain option 'format'",
		},
		{
			name:    "forced analyze json rejected",
			options: []OptionElem{opt(FormatOption, "json")},
			mode:    "ANALYZE",
			code:    moerr.ErrNotSupported,
			errText: "EXPLAIN ANALYZE FORMAT=JSON",
		},
		{
			name:    "forced phyplan json rejected",
			options: []OptionElem{opt(FormatOption, "json")},
			mode:    "PHYPLAN",
			code:    moerr.ErrNotSupported,
			errText: "EXPLAIN PHYPLAN FORMAT=JSON",
		},
		{
			name:    "check json rejected",
			options: []OptionElem{opt(FormatOption, "json"), opt(CheckOption, "[]")},
			code:    moerr.ErrNotSupported,
			errText: "EXPLAIN FORMAT=JSON does not support CHECK",
		},
		{
			name:    "forced analyze traditional rejected",
			options: []OptionElem{opt(FormatOption, "traditional")},
			mode:    "ANALYZE",
			code:    moerr.ErrNotSupported,
			errText: "EXPLAIN ANALYZE FORMAT=TRADITIONAL",
		},
		{
			name:    "forced phyplan traditional rejected",
			options: []OptionElem{opt(FormatOption, "traditional")},
			mode:    "PHYPLAN",
			code:    moerr.ErrNotSupported,
			errText: "EXPLAIN PHYPLAN FORMAT=TRADITIONAL",
		},
		{
			name:    "check traditional rejected",
			options: []OptionElem{opt(FormatOption, "traditional"), opt(CheckOption, "[]")},
			code:    moerr.ErrNotSupported,
			errText: "EXPLAIN FORMAT=TRADITIONAL does not support CHECK",
		},
		{
			name:    "forced phyplan tree rejected",
			options: []OptionElem{opt(FormatOption, "tree")},
			mode:    "PHYPLAN",
			code:    moerr.ErrNotSupported,
			errText: "EXPLAIN PHYPLAN FORMAT=TREE",
		},
		{
			name:    "check tree rejected",
			options: []OptionElem{opt(FormatOption, "tree"), opt(CheckOption, "[]")},
			code:    moerr.ErrNotSupported,
			errText: "EXPLAIN FORMAT=TREE does not support CHECK",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseExplainOptions(ctx, tc.options, tc.mode)
			require.Truef(t, moerr.IsMoErrCode(err, tc.code), "got %v", err)
			require.ErrorContains(t, err, tc.errText)
		})
	}
}
