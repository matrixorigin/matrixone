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

package catalog

const (
	MOPropertyGraphs            = "mo_property_graphs"
	MOPropertyGraphDependencies = "mo_property_graph_dependencies"
	MOPropertyGraphGrants       = "mo_property_graph_grants"

	MoPropertyGraphGrantsDDL = `create table mo_catalog.mo_property_graph_grants (
		graph_id uuid not null,
		role_id int not null,
		grantor_role_id int not null,
		with_grant_option bool not null,
		primary key (graph_id, role_id, grantor_role_id)
	)`
	MoPropertyGraphsDDL = `create table mo_catalog.mo_property_graphs (
		database_id bigint unsigned not null,
		graph_name varbinary(1024) not null,
		graph_id uuid not null,
		owner_id int unsigned not null,
		definition_version int unsigned not null,
		definition longtext not null,
		primary key (database_id, graph_name)
	)`
	MoPropertyGraphDependenciesDDL = `create table mo_catalog.mo_property_graph_dependencies (
		relation_id bigint unsigned not null,
		graph_id uuid not null,
		primary key (relation_id, graph_id),
		index graph_lookup (graph_id)
	)`
)
