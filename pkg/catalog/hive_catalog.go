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

const HiveCatalogs = "mo_hive_catalogs"
const HiveCatalogsDDL = `create table mo_catalog.mo_hive_catalogs (
    catalog_id bigint unsigned not null auto_increment primary key,
    name varchar(300) not null unique key,
    metastore_uri varchar(2048) not null,
    storage_stage varchar(300) not null
)`
