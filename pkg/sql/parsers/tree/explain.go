// Copyright 2021 Matrix Origin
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
	"encoding/json"
	"strconv"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
)

func init() {
	reuse.CreatePool(
		func() *ExplainStmt { return &ExplainStmt{} },
		func(e *ExplainStmt) { e.reset() },
		reuse.DefaultOptions[ExplainStmt](), //.
	) //WithEnableChecker()

	reuse.CreatePool(
		func() *ExplainAnalyze { return &ExplainAnalyze{} },
		func(e *ExplainAnalyze) { e.reset() },
		reuse.DefaultOptions[ExplainAnalyze](), //.
	) //WithEnableChecker()

	reuse.CreatePool(
		func() *ExplainFor { return &ExplainFor{} },
		func(e *ExplainFor) { e.reset() },
		reuse.DefaultOptions[ExplainFor](), //.
	) //WithEnableChecker()

	reuse.CreatePool(
		func() *ExplainPhyPlan { return &ExplainPhyPlan{} },
		func(e *ExplainPhyPlan) { e.reset() },
		reuse.DefaultOptions[ExplainPhyPlan](), //.
	) //WithEnableChecker()
}

type Explain interface {
	Statement
}

type explainImpl struct {
	Explain
	Statement Statement
	Format    string
	Options   []OptionElem
}

func (e *explainImpl) Free() {
}

// EXPLAIN stmt statement
type ExplainStmt struct {
	explainImpl
}

func (node *ExplainStmt) Format(ctx *FmtCtx) {
	ctx.WriteString("explain")
	if len(node.Options) > 0 {
		ctx.WriteString(" (")
		var temp string
		for _, v := range node.Options {
			temp += v.Name
			if v.Value != "NULL" {
				temp += " " + v.Value
			}
			temp += ","
		}
		ctx.WriteString(temp[:len(temp)-1] + ")")
	}

	stmt := node.explainImpl.Statement
	switch st := stmt.(type) {
	case *ShowColumns:
		if st.Table != nil {
			ctx.WriteByte(' ')
			st.Table.ToTableName().Format(ctx)
		}
		if st.ColName != nil {
			ctx.WriteByte(' ')
			st.ColName.Format(ctx)
		}
	default:
		if stmt != nil {
			ctx.WriteByte(' ')
			stmt.Format(ctx)
		}
	}
}

func (node *ExplainStmt) GetStatementType() string { return "Explain" }
func (node *ExplainStmt) GetQueryType() string     { return QueryTypeOth }

// EXPLAIN FOR CONNECTION statement

func (node *ExplainStmt) Free() {
	reuse.Free(node, nil)
}

func (node *ExplainStmt) reset() {
	*node = ExplainStmt{}
}

func (node ExplainStmt) TypeName() string { return "tree.ExplainStmt" }

func NewExplainStmt(stmt Statement, f string) *ExplainStmt {
	ex := reuse.Alloc[ExplainStmt](nil)
	ex.explainImpl.Statement = stmt
	ex.explainImpl.Format = f
	return ex
}

// EXPLAIN ANALYZE statement
type ExplainAnalyze struct {
	explainImpl
}

func (node *ExplainAnalyze) Format(ctx *FmtCtx) {
	ctx.WriteString("explain")
	if len(node.Options) > 0 {
		ctx.WriteString(" (")
		var temp string
		for _, v := range node.Options {
			temp += v.Name
			if v.Value != "NULL" {
				temp += " " + v.Value
			}
			temp += ","
		}
		ctx.WriteString(temp[:len(temp)-1] + ")")
	}

	stmt := node.explainImpl.Statement
	switch st := stmt.(type) {
	case *ShowColumns:
		if st.Table != nil {
			ctx.WriteByte(' ')
			st.Table.ToTableName().Format(ctx)
		}
		if st.ColName != nil {
			ctx.WriteByte(' ')
			st.ColName.Format(ctx)
		}
	default:
		if stmt != nil {
			ctx.WriteByte(' ')
			stmt.Format(ctx)
		}
	}
}

func (node *ExplainAnalyze) GetStatementType() string { return "Explain Analyze" }
func (node *ExplainAnalyze) GetQueryType() string     { return QueryTypeOth }

func (node *ExplainAnalyze) Free() {
	reuse.Free(node, nil)
}

func (node *ExplainAnalyze) reset() {
	*node = ExplainAnalyze{}
}

func (node ExplainAnalyze) TypeName() string { return "tree.ExplainAnalyze" }

func NewExplainAnalyze(stmt Statement, f string) *ExplainAnalyze {
	ex := reuse.Alloc[ExplainAnalyze](nil)
	ex.explainImpl.Statement = stmt
	ex.explainImpl.Format = f
	return ex
}

// EXPLAIN FOR CONNECTION statement
type ExplainFor struct {
	explainImpl
	ID uint64
}

func (node *ExplainFor) Format(ctx *FmtCtx) {
	ctx.WriteString("explain format = ")
	ctx.WriteString(node.explainImpl.Format)
	ctx.WriteString(" for connection ")
	ctx.WriteString(strconv.FormatInt(int64(node.ID), 10))
}

func (node *ExplainFor) GetStatementType() string { return "Explain Format" }
func (node *ExplainFor) GetQueryType() string     { return QueryTypeOth }

func (node *ExplainFor) Free() {
	reuse.Free(node, nil)
}

func (node *ExplainFor) reset() {
	*node = ExplainFor{}
}

func (node ExplainFor) TypeName() string { return "tree.ExplainFor" }

func NewExplainFor(f string, id uint64) *ExplainFor {
	ex := reuse.Alloc[ExplainFor](nil)
	ex.explainImpl = explainImpl{Statement: nil, Format: f}
	ex.ID = id
	return ex
}

type OptionElem struct {
	Name  string
	Value string
}

const (
	PhyPlanOption = "phyplan"
	AnalyzeOption = "analyze"
	VerboseOption = "verbose"
	ForceOption   = "force"
	CheckOption   = "check"
	FormatOption  = "format"
)

func MakeOptionElem(name string, value string) OptionElem {
	return OptionElem{
		Name:  name,
		Value: value,
	}
}

// OptionContains checks if the option is in the options list and
// returns the value of the option
func OptionContains(options []OptionElem, option string) bool {
	if len(options) > 0 {
		for _, o := range options {
			if strings.EqualFold(o.Name, option) {
				return true
			}
		}
	}
	return false
}

func MakeExplainStmt(stmt Statement, options []OptionElem) Statement {
	format := explainOptionFormat(options)
	if explainOptionEnabled(options, PhyPlanOption) {
		explainStmt := NewExplainPhyPlan(stmt, format)
		explainStmt.Options = options
		return explainStmt
	} else if explainOptionEnabled(options, AnalyzeOption) {
		explainStmt := NewExplainAnalyze(stmt, format)
		explainStmt.Options = options
		return explainStmt
	} else {
		explainStmt := NewExplainStmt(stmt, format)
		explainStmt.Options = options
		return explainStmt
	}
}

// ParsedExplainOptions holds normalized, validated EXPLAIN options shared
// across planner admission, prepared-statement metadata, and frontend
// execution/rendering.
type ParsedExplainOptions struct {
	Format    string
	Verbose   bool
	Analyze   bool
	PhyPlan   bool
	HasCheck  bool
	CheckExpr []string
}

// ParseExplainOptions is the single authoritative validator and normalizer for
// EXPLAIN options. forcedMode ("ANALYZE" or "PHYPLAN") enforces the execution
// mode selected by the statement node even when options is empty.
func ParseExplainOptions(ctx context.Context, options []OptionElem, forcedMode string) (ParsedExplainOptions, error) {
	res := ParsedExplainOptions{Format: "text"}
	if len(options) > 0 {
		seen := make(map[string]struct{}, len(options))
		for _, option := range options {
			name := strings.ToLower(strings.TrimSpace(option.Name))
			if _, exists := seen[name]; exists {
				return ParsedExplainOptions{}, moerr.NewInvalidInputf(ctx, "duplicate explain option '%s'", option.Name)
			}
			seen[name] = struct{}{}

			switch name {
			case VerboseOption:
				val, ok := parseExplainBool(option.Value)
				if !ok {
					return ParsedExplainOptions{}, moerr.NewInvalidInputf(ctx, "invalid explain option '%s', valud '%s'", option.Name, option.Value)
				}
				res.Verbose = val
			case AnalyzeOption:
				val, ok := parseExplainBool(option.Value)
				if !ok {
					return ParsedExplainOptions{}, moerr.NewInvalidInputf(ctx, "invalid explain option '%s', valud '%s'", option.Name, option.Value)
				}
				res.Analyze = val
			case PhyPlanOption:
				val, ok := parseExplainBool(option.Value)
				if !ok {
					return ParsedExplainOptions{}, moerr.NewInvalidInputf(ctx, "invalid explain option '%s', valud '%s'", option.Name, option.Value)
				}
				res.PhyPlan = val
			case FormatOption:
				format, supported, ok := normalizeExplainFormat(option.Value)
				if !supported {
					return ParsedExplainOptions{}, moerr.NewNotSupportedf(ctx, "Unsupport explain format '%s'", option.Value)
				}
				if !ok {
					return ParsedExplainOptions{}, moerr.NewInvalidInputf(ctx, "invalid explain option '%s', valud '%s'", option.Name, option.Value)
				}
				res.Format = format
			case CheckOption:
				res.HasCheck = true
				trimmed := strings.TrimSpace(option.Value)
				if strings.EqualFold(trimmed, "NULL") {
					return ParsedExplainOptions{}, moerr.NewInvalidInputf(ctx, "invalid explain option '%s', valud '%s'", option.Name, option.Value)
				}
				if err := json.Unmarshal([]byte(option.Value), &res.CheckExpr); err != nil {
					return ParsedExplainOptions{}, moerr.NewInvalidInputf(ctx, "invalid explain option '%s', valud '%s': %s", option.Name, option.Value, err.Error())
				}
			default:
				return ParsedExplainOptions{}, moerr.NewInvalidInputf(ctx, "invalid explain option '%s', valud '%s'", option.Name, option.Value)
			}
		}
	}

	switch strings.ToUpper(strings.TrimSpace(forcedMode)) {
	case "ANALYZE":
		res.Analyze = true
	case "PHYPLAN":
		res.PhyPlan = true
	}

	switch res.Format {
	case "json":
		if res.Analyze {
			return ParsedExplainOptions{}, moerr.NewNotSupported(ctx, "EXPLAIN ANALYZE FORMAT=JSON is not supported")
		}
		if res.PhyPlan {
			return ParsedExplainOptions{}, moerr.NewNotSupported(ctx, "EXPLAIN PHYPLAN FORMAT=JSON is not supported")
		}
		if res.HasCheck {
			return ParsedExplainOptions{}, moerr.NewNotSupported(ctx, "EXPLAIN FORMAT=JSON does not support CHECK")
		}
	case "traditional":
		if res.Analyze {
			return ParsedExplainOptions{}, moerr.NewNotSupported(ctx, "EXPLAIN ANALYZE FORMAT=TRADITIONAL is not supported")
		}
		if res.PhyPlan {
			return ParsedExplainOptions{}, moerr.NewNotSupported(ctx, "EXPLAIN PHYPLAN FORMAT=TRADITIONAL is not supported")
		}
		if res.HasCheck {
			return ParsedExplainOptions{}, moerr.NewNotSupported(ctx, "EXPLAIN FORMAT=TRADITIONAL does not support CHECK")
		}
	case "tree":
		if res.PhyPlan {
			return ParsedExplainOptions{}, moerr.NewNotSupported(ctx, "EXPLAIN PHYPLAN FORMAT=TREE is not supported")
		}
		if res.HasCheck {
			return ParsedExplainOptions{}, moerr.NewNotSupported(ctx, "EXPLAIN FORMAT=TREE does not support CHECK")
		}
	}

	return res, nil
}

// ExplainOptionFormat extracts and normalizes the first FORMAT option value for
// AST routing and fallback metadata lookup.
func ExplainOptionFormat(options []OptionElem) string {
	return explainOptionFormat(options)
}

func normalizeExplainFormat(raw string) (string, bool, bool) {
	value := strings.ToUpper(strings.Trim(strings.TrimSpace(raw), "'\""))
	switch value {
	case "TEXT":
		return "text", true, true
	case "JSON":
		return "json", true, true
	case "TREE":
		return "tree", true, true
	case "TRADITIONAL":
		return "traditional", true, true
	case "DOT":
		return "dot", false, false
	default:
		return "", true, false
	}
}

func parseExplainBool(raw string) (bool, bool) {
	value := strings.Trim(strings.TrimSpace(raw), "'\"")
	if strings.EqualFold(value, "TRUE") || strings.EqualFold(value, "NULL") {
		return true, true
	}
	if strings.EqualFold(value, "FALSE") {
		return false, true
	}
	return false, false
}

func explainOptionFormat(options []OptionElem) string {
	for _, elem := range options {
		if !strings.EqualFold(elem.Name, FormatOption) {
			continue
		}
		value := strings.Trim(strings.TrimSpace(elem.Value), "'\"")
		if value == "" {
			break
		}
		if format, _, ok := normalizeExplainFormat(value); ok {
			return format
		}
		return strings.ToLower(value)
	}
	return "text"
}

// explainOptionEnabled distinguishes an option being present from an option
// whose value enables the execution mode. Parenthesized EXPLAIN accepts
// ANALYZE FALSE, which must remain a regular (non-executing) EXPLAIN.
func explainOptionEnabled(options []OptionElem, option string) bool {
	for _, elem := range options {
		if !strings.EqualFold(elem.Name, option) {
			continue
		}
		val, ok := parseExplainBool(elem.Value)
		return ok && val
	}
	return false
}

// --------------------------------------------------------------------------------------
// EXPLAIN PhyPlan statement
type ExplainPhyPlan struct {
	explainImpl
}

func (node *ExplainPhyPlan) Format(ctx *FmtCtx) {
	ctx.WriteString("explain")
	if len(node.Options) > 0 {
		ctx.WriteString(" (")
		var temp string
		for _, v := range node.Options {
			temp += v.Name
			if v.Value != "NULL" {
				temp += " " + v.Value
			}
			temp += ","
		}
		ctx.WriteString(temp[:len(temp)-1] + ")")
	}

	stmt := node.explainImpl.Statement
	switch st := stmt.(type) {
	case *ShowColumns:
		if st.Table != nil {
			ctx.WriteByte(' ')
			st.Table.ToTableName().Format(ctx)
		}
		if st.ColName != nil {
			ctx.WriteByte(' ')
			st.ColName.Format(ctx)
		}
	default:
		if stmt != nil {
			ctx.WriteByte(' ')
			stmt.Format(ctx)
		}
	}
}

func (node *ExplainPhyPlan) GetStatementType() string { return "Explain PhyPlan" }
func (node *ExplainPhyPlan) GetQueryType() string     { return QueryTypeOth }

func (node *ExplainPhyPlan) Free() {
	reuse.Free(node, nil)
}

func (node *ExplainPhyPlan) reset() {
	*node = ExplainPhyPlan{}
}

func (node ExplainPhyPlan) TypeName() string { return "tree.ExplainPhyPlan" }

func NewExplainPhyPlan(stmt Statement, f string) *ExplainPhyPlan {
	ex := reuse.Alloc[ExplainPhyPlan](nil)
	ex.explainImpl.Statement = stmt
	ex.explainImpl.Format = f
	return ex
}
