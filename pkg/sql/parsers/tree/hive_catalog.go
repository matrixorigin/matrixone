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

type CreateHiveCatalog struct {
	statementImpl
	Name        Identifier
	IfNotExists bool
	Options     IcebergOptions
}

func (node *CreateHiveCatalog) Format(ctx *FmtCtx) {
	ctx.WriteString("create hive catalog ")
	if node.IfNotExists {
		ctx.WriteString("if not exists ")
	}
	ctx.WriteIdentifier(node.Name)
	if len(node.Options) > 0 {
		ctx.WriteString(" with (")
		node.Options.Format(ctx)
		ctx.WriteByte(')')
	}
}

func (node *CreateHiveCatalog) GetStatementType() string { return "Create Hive Catalog" }
func (node *CreateHiveCatalog) GetQueryType() string     { return QueryTypeDDL }
func (node *CreateHiveCatalog) StmtKind() StmtKind       { return frontendStatusTyp }
func (node *CreateHiveCatalog) Free()                    {}

type DropHiveCatalog struct {
	statementImpl
	Name     Identifier
	IfExists bool
}

func (node *DropHiveCatalog) Format(ctx *FmtCtx) {
	ctx.WriteString("drop hive catalog ")
	if node.IfExists {
		ctx.WriteString("if exists ")
	}
	ctx.WriteIdentifier(node.Name)
}

func (node *DropHiveCatalog) GetStatementType() string { return "Drop Hive Catalog" }
func (node *DropHiveCatalog) GetQueryType() string     { return QueryTypeDDL }
func (node *DropHiveCatalog) StmtKind() StmtKind       { return frontendStatusTyp }
func (node *DropHiveCatalog) Free()                    {}

type ShowHiveMetadata struct {
	statementImpl
	Catalog, Database Identifier
}

func (n *ShowHiveMetadata) Format(ctx *FmtCtx) {
	if n.Catalog == "" {
		ctx.WriteString("show hive catalogs")
		return
	}
	if n.Database != "" {
		ctx.WriteString("show hive tables in database ")
		ctx.WriteIdentifier(n.Database)
	} else {
		ctx.WriteString("show hive databases")
	}
	ctx.WriteString(" in catalog ")
	ctx.WriteIdentifier(n.Catalog)
}
func (*ShowHiveMetadata) GetStatementType() string { return "Show Hive Metadata" }
func (*ShowHiveMetadata) GetQueryType() string     { return QueryTypeOth }
func (*ShowHiveMetadata) StmtKind() StmtKind       { return compositeResRowType }
func (*ShowHiveMetadata) Free()                    {}
