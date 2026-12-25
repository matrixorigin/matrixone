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

// CheckTableOption represents an option for the CHECK TABLE statement.
type CheckTableOption int

const (
	CheckTableOptionNone CheckTableOption = iota
	CheckTableOptionExtended
	CheckTableOptionForUpgrade
	CheckTableOptionQuick
	CheckTableOptionFast
	CheckTableOptionMedium
	CheckTableOptionChanged
)

func (opt CheckTableOption) String() string {
	switch opt {
	case CheckTableOptionForUpgrade:
		return "for upgrade"
	case CheckTableOptionQuick:
		return "quick"
	case CheckTableOptionFast:
		return "fast"
	case CheckTableOptionMedium:
		return "medium"
	case CheckTableOptionExtended:
		return "extended"
	case CheckTableOptionChanged:
		return "changed"
	default:
		return ""
	}
}

type CheckTableStmt struct {
	statementImpl
	Tables  TableNames
	Option  CheckTableOption
	Options []CheckTableOption
}

func NewCheckTableStmt(tables TableNames, opts ...CheckTableOption) *CheckTableStmt {
	var filtered []CheckTableOption
	for _, opt := range opts {
		if opt != CheckTableOptionNone {
			filtered = append(filtered, opt)
		}
	}
	first := CheckTableOptionNone
	if len(filtered) > 0 {
		first = filtered[0]
	}
	return &CheckTableStmt{
		Tables:  tables,
		Option:  first,
		Options: filtered,
	}
}

func (node *CheckTableStmt) Format(ctx *FmtCtx) {
	ctx.WriteString("check table ")
	formatTableNames(ctx, node.Tables)
	if len(node.Options) > 0 {
		for _, opt := range node.Options {
			if s := opt.String(); s != "" {
				ctx.WriteByte(' ')
				ctx.WriteString(s)
			}
		}
		return
	}
	if s := node.Option.String(); s != "" {
		ctx.WriteByte(' ')
		ctx.WriteString(s)
	}
}

func (node *CheckTableStmt) StmtKind() StmtKind { return compositeResRowType }

func (node *CheckTableStmt) GetStatementType() string { return "Check Table" }
func (node *CheckTableStmt) GetQueryType() string     { return QueryTypeOth }
