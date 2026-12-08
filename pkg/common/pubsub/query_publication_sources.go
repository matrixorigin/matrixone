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
	"fmt"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
)

const queryPublicationSourceCatalog = catalog.MOTaskDB + "." + catalog.MO_QUERY_PUBLICATION_SOURCES

const QueryPublicationSourceCatalogComment = "MatrixOne query publication source directory v1"

const QueryPublicationSourceCatalogDDL = `create table ` + queryPublicationSourceCatalog + ` (
	account_id int not null,
	database_id bigint unsigned not null,
	logical_id bigint unsigned not null,
	pub_name varchar(64) not null,
	primary key (account_id, database_id, logical_id, pub_name)
) comment='` + QueryPublicationSourceCatalogComment + `'`

// QueryPublicationSourceIDs returns the distinct keys derived from the
// definition, including sources currently unavailable in storage. The
// definition and storage identity checks still decide whether a source binds.
func QueryPublicationSourceIDs(definition *QueryPublicationDefinition) []uint64 {
	if definition == nil {
		return nil
	}
	ids := make([]uint64, 0, len(definition.Sources))
	for _, source := range definition.Sources {
		if source.LogicalID != 0 && source.LogicalID != InvalidQueryPublicationTable {
			ids = append(ids, source.LogicalID)
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

func QueryPublicationSourceCandidatesSQL(account uint32, database, logicalID uint64) string {
	return "select pub_name from " + queryPublicationSourceCatalog + " where " +
		queryPublicationSourcePrefix(account, database, logicalID) + " order by pub_name"
}

func queryPublicationSourcePrefix(account uint32, database, logicalID uint64) string {
	return fmt.Sprintf("account_id=%d and database_id=%d and logical_id=%d", int32(account), database, logicalID)
}

func DeleteQueryPublicationSourceSQL(account uint32, database, logicalID uint64, name string) string {
	return "delete from " + queryPublicationSourceCatalog + " where " +
		queryPublicationSourcePrefix(account, database, logicalID) + " and pub_name=" + sqlquote.String(name)
}

// DeleteCorruptQueryPublicationSourcesSQL recovers the source footprint when a
// corrupt catalog definition cannot provide its keys.
func DeleteCorruptQueryPublicationSourcesSQL(account uint32, name string) string {
	return fmt.Sprintf("delete from %s where account_id=%d and pub_name=%s",
		queryPublicationSourceCatalog, int32(account), sqlquote.String(name))
}

func InsertQueryPublicationSourcesSQL(account uint32, database uint64, name string, ids []uint64) string {
	if len(ids) == 0 {
		return ""
	}
	values := make([]string, 0, len(ids))
	name = sqlquote.String(name)
	for _, id := range ids {
		values = append(values, fmt.Sprintf("(%d,%d,%d,%s)", int32(account), database, id, name))
	}
	return "insert into " + queryPublicationSourceCatalog + " (account_id,database_id,logical_id,pub_name) values " + strings.Join(values, ",")
}
