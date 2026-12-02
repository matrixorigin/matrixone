// Copyright 2021 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package pubsub

import (
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
)

const (
	// AccountAll is the value of account_list column in table mo_pubs
	AccountAll = "all"
	// AccountAllOutput is the value of sub_account column of command `show publication`
	AccountAllOutput = "*"
	// TableAll is the value of table_list column in table mo_pubs
	TableAll = "*"
	Sep      = ","
	// PubAllAccounts is the accounts which have privilege to publish to-all publications, separated by comma
	PubAllAccounts = "*"
)

type SubStatus int

const (
	SubStatusNormal SubStatus = iota
	SubStatusNotAuthorized
	SubStatusDeleted
)

type AccountInfo struct {
	Id            int32
	Name          string
	Status        string
	Version       uint64
	SuspendedTime string
}

type PubInfo struct {
	PubAccountId   uint32
	PubAccountName string
	PubName        string
	DbName         string
	DbId           uint64
	TablesStr      string
	SubAccountsStr string
	CreateTime     string
	UpdateTime     string
	Owner          uint32
	Creator        uint32
	Comment        string
	ScopeKind      uint8
	// ScopePersisted is false for catalog schemas that precede scope_kind.
	ScopePersisted   bool
	QueryDefinition  string
	QueryUnavailable bool
	// Invalid scope remains addressable for revoke and DROP.
	InvalidScope bool
}

func (pubInfo *PubInfo) IsQuery() bool {
	return pubInfo.ScopeKind == PublicationScopeQuery
}

func (pubInfo *PubInfo) DisplayTables() string {
	if pubInfo.IsQuery() && !pubInfo.InvalidScope && !pubInfo.QueryUnavailable {
		return pubInfo.PubName
	}
	return pubInfo.TablesStr
}

func (pubInfo *PubInfo) GetSubAccountNames() (names []string) {
	return SplitAccounts(pubInfo.SubAccountsStr)
}

func (pubInfo *PubInfo) InSubAccounts(accountName string) bool {
	if strings.ToLower(pubInfo.SubAccountsStr) == AccountAll {
		return true
	}

	for name := range strings.SplitSeq(pubInfo.SubAccountsStr, Sep) {
		if name == accountName {
			return true
		}
	}
	return false
}

// PublicationSourceOwnerAuthorized is the common source-owner admission rule.
// targetsOwnerOnly must be established from the current authorization catalog,
// independently of the historical catalog used to read the admitted source.
func PublicationSourceOwnerAuthorized(publisherID, ownerID uint32, targetsOwnerOnly bool) bool {
	return publisherID == ownerID || publisherID == catalog.System_Account || targetsOwnerOnly
}

func (pubInfo *PubInfo) GetCreateSql() string {
	if pubInfo.InvalidScope {
		return ""
	}
	sql := "CREATE PUBLICATION " + sqlquote.Ident(pubInfo.PubName) + " DATABASE " + sqlquote.Ident(pubInfo.DbName)
	// Catalog lists contain names, not SQL: quote each member separately,
	// while retaining the all-tables and all-accounts sentinel semantics.
	if pubInfo.IsQuery() {
		definition, err := DecodeQueryPublication(pubInfo.QueryDefinition)
		if err != nil {
			return ""
		}
		sql += " QUERY (" + definition.SQL + ")"
	} else if pubInfo.TablesStr != TableAll {
		tables := strings.Split(pubInfo.TablesStr, Sep)
		for i := range tables {
			tables[i] = sqlquote.Ident(tables[i])
		}
		sql += " TABLE " + strings.Join(tables, Sep)
	}
	if strings.EqualFold(pubInfo.SubAccountsStr, AccountAll) {
		sql += " ACCOUNT " + AccountAll
	} else if pubInfo.IsQuery() && pubInfo.SubAccountsStr == "" {
		sql += " ACCOUNT ()"
	} else {
		accounts := pubInfo.GetSubAccountNames()
		for i := range accounts {
			accounts[i] = sqlquote.Ident(accounts[i])
		}
		sql += " ACCOUNT " + strings.Join(accounts, Sep)
	}
	if len(pubInfo.Comment) > 0 {
		sql += " COMMENT " + sqlquote.String(pubInfo.Comment)
	}
	return sql
}

type SubInfo struct {
	SubAccountId   int32
	SubAccountName string
	SubName        string
	SubTime        string
	PubAccountId   int32
	PubAccountName string
	PubName        string
	PubDbName      string
	PubTables      string
	PubTime        string
	PubComment     string
	Status         SubStatus
}
