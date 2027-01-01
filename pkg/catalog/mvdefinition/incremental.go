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

package mvdefinition

import (
	"encoding/base64"
	"encoding/json"
	"slices"
	"strings"
)

type Aggregate struct {
	Kind             string `json:"kind"`
	InputExpression  string `json:"input_expression,omitempty"`
	OutputColumn     string `json:"output_column"`
	StateSumColumn   string `json:"state_sum_column,omitempty"`
	StateCountColumn string `json:"state_count_column,omitempty"`
	StateIndex       int    `json:"state_index,omitempty"`
}

type Group struct {
	Expression   string `json:"expression"`
	OutputColumn string `json:"output_column"`
}

type Incremental struct {
	Version        int         `json:"version,omitempty"`
	Strategy       string      `json:"strategy,omitempty"`
	SourceAlias    string      `json:"source_alias"`
	SourceColumns  []string    `json:"source_columns"`
	Filter         string      `json:"filter,omitempty"`
	Groups         []Group     `json:"groups"`
	Aggregates     []Aggregate `json:"aggregates"`
	GroupKeyColumn string      `json:"group_key_column"`
	RowCountColumn string      `json:"row_count_column"`
	StateColumns   []string    `json:"state_columns"`
	StateTable     string      `json:"state_table,omitempty"`
	BranchID       int         `json:"branch_id,omitempty"`
	SourceDatabase string      `json:"source_database,omitempty"`
	SourceTable    string      `json:"source_table,omitempty"`
	Branches       []Branch    `json:"branches,omitempty"`
}

// RebuildGroups reports whether a leaf needs a boundary read for this batch.
// HAVING and floating aggregates depend on the entire group. MIN/MAX
// can merge new values directly, but cannot retract an old extremum.
func (d *Incremental) RebuildGroups(deleting bool) bool {
	return d.Strategy == "hybrid-affected-group" || deleting && d.Strategy == "hybrid-state" &&
		slices.ContainsFunc(d.Aggregates, func(a Aggregate) bool { return a.Kind == "min" || a.Kind == "max" })
}

type Branch struct {
	Description *Incremental `json:"description"`
}

func DecodeIncremental(encoded string) (*Incremental, error) {
	if len(encoded) > base64.StdEncoding.EncodedLen(MaxDefinitionBytes) {
		return nil, Invalid("materialized view definition exceeds size limit")
	}
	b, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, Invalid("invalid materialized view incremental specification encoding: %v", err)
	}
	var desc Incremental
	if err := json.Unmarshal(b, &desc); err != nil {
		return nil, Invalid("invalid materialized view incremental specification: %v", err)
	}
	if err := validateIncremental(&desc, false); err != nil {
		return nil, err
	}
	return &desc, nil
}

func validateIncremental(desc *Incremental, nested bool) error {
	version := 2
	if nested || desc.Strategy == "union-all" {
		version = 3
	}
	if desc.Version != version {
		return Invalid("unsupported materialized view incremental specification version %d", desc.Version)
	}
	if desc.Strategy == "union-all" {
		if nested || len(desc.Branches) < 2 || len(desc.Branches) > MaxSources || desc.GroupKeyColumn == "" ||
			desc.RowCountColumn == "" || len(desc.StateColumns) == 0 {
			return Invalid("invalid materialized view UNION ALL incremental specification")
		}
		branchIDs := make(map[int]struct{}, len(desc.Branches))
		for _, item := range desc.Branches {
			branch := item.Description
			if branch == nil || branch.BranchID <= 0 ||
				branch.StateTable != desc.StateTable || branch.GroupKeyColumn != desc.GroupKeyColumn || branch.RowCountColumn != desc.RowCountColumn ||
				!slices.Equal(branch.StateColumns, desc.StateColumns) {
				return Invalid("invalid materialized view UNION ALL branch specification")
			}
			if _, exists := branchIDs[branch.BranchID]; exists {
				return Invalid("duplicate materialized view UNION ALL branch identity")
			}
			branchIDs[branch.BranchID] = struct{}{}
			if err := validateIncremental(branch, true); err != nil {
				return err
			}
		}
		return nil
	}
	if desc.Strategy != "direct-delta" && desc.Strategy != "hybrid-state" && desc.Strategy != "hybrid-affected-group" {
		return Invalid("unsupported materialized view incremental strategy")
	}
	if (desc.Strategy == "direct-delta") != (desc.StateTable == "") {
		return Invalid("invalid materialized view auxiliary state for %s", desc.Strategy)
	}
	if desc.Strategy == "hybrid-affected-group" && len(desc.Aggregates) != 0 {
		return Invalid("a materialized view group rebuild cannot have delta accumulators")
	}
	if len(desc.Branches) != 0 {
		return Invalid("nested materialized view incremental branches are not supported")
	}
	if desc.SourceDatabase == "" || desc.SourceTable == "" || desc.SourceAlias == "" || len(desc.SourceColumns) == 0 ||
		desc.GroupKeyColumn == "" || len(desc.Groups) == 0 ||
		desc.RowCountColumn == "" || len(desc.StateColumns) == 0 {
		return Invalid("incomplete materialized view incremental specification")
	}
	for _, group := range desc.Groups {
		if group.Expression == "" || group.OutputColumn == "" {
			return Invalid("invalid materialized view incremental group")
		}
	}
	for _, agg := range desc.Aggregates {
		if !strings.HasSuffix(agg.Kind, "_distinct") && agg.StateIndex != 0 {
			return Invalid("unexpected materialized view aggregate state index")
		}
		switch agg.Kind {
		case "count_star":
		case "count_column":
			if agg.InputExpression == "" {
				return Invalid("incremental COUNT requires an input")
			}
		case "sum", "avg":
			if agg.InputExpression == "" || agg.StateSumColumn == "" || agg.StateCountColumn == "" {
				return Invalid("incremental %s requires input and state", strings.ToUpper(agg.Kind))
			}
		case "min", "max":
			if agg.InputExpression == "" {
				return Invalid("incremental %s requires an input", strings.ToUpper(agg.Kind))
			}
			if desc.StateTable == "" {
				return Invalid("incremental %s requires group state", strings.ToUpper(agg.Kind))
			}
		case "count_distinct":
			if desc.StateTable == "" || agg.InputExpression == "" || agg.StateIndex <= 0 {
				return Invalid("incremental COUNT(DISTINCT) requires versioned auxiliary state")
			}
		case "sum_distinct", "avg_distinct":
			if desc.StateTable == "" || agg.InputExpression == "" || agg.StateIndex <= 0 || agg.StateSumColumn == "" || agg.StateCountColumn == "" {
				return Invalid("incremental %s(DISTINCT) requires versioned auxiliary state", strings.ToUpper(strings.TrimSuffix(agg.Kind, "_distinct")))
			}
		default:
			return Invalid("incremental aggregate %q is not supported", agg.Kind)
		}
	}
	return nil
}
