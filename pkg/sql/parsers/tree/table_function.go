// Copyright 2022 Matrix Origin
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

package tree

import "strings"

const (
	SQLTVFName        = "sql_tvf"
	MOPluginTableName = "moplugin_table"
)

// HasKnownTableExecutionEffect reports table functions that can run external
// code or SQL capable of writes beyond the statement's transaction.
func HasKnownTableExecutionEffect(name string) bool {
	return strings.EqualFold(name, SQLTVFName) || strings.EqualFold(name, MOPluginTableName)
}

type TableFunction struct {
	statementImpl
	Func       *FuncExpr
	SelectStmt *Select
}

func (t *TableFunction) Format(ctx *FmtCtx) {
	if t.Func != nil {
		t.Func.Format(ctx)
	}
}

func (t TableFunction) Id() string {
	return t.Func.Func.FunctionReference.(*UnresolvedName).ColName()
}

func (t *TableFunction) GetStatementType() string { return "Table Function" }
func (t *TableFunction) GetQueryType() string     { return QueryTypeOth }
