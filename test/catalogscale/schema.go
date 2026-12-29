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

package main

import (
	"fmt"
	"strings"
)

// tableRef names one table of the test. Its key type follows from its number.
type tableRef struct {
	account, database, table int
}

func (c *config) accountName(account int) string { return fmt.Sprintf("%s%06d", c.prefix, account) }

func databaseName(database int) string { return fmt.Sprintf("db%03d", database) }

func tableName(table int) string { return fmt.Sprintf("t%05d", table) }

func (t tableRef) String() string {
	return databaseName(t.database) + "." + tableName(t.table)
}

var primaryKeys = [...]string{"k1", "k2", "k1, k2", "k2, k3"}

func (t tableRef) createSQL(indexes int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "create table if not exists %s ("+
		"k1 bigint not null, k2 varchar(32) not null, k3 varchar(32) not null, "+
		"c_int int, c_big bigint, c_float double, c_dec decimal(12,2), c_str varchar(64), c_time datetime, c_json json, "+
		"primary key (%s)", t, primaryKeys[t.table%len(primaryKeys)])
	if indexes > 0 {
		b.WriteString(", key idx_int (c_int)")
	}
	if indexes > 1 {
		b.WriteString(", key idx_str (c_str)")
	}
	b.WriteString(")")
	return b.String()
}

func (t tableRef) insertSQL(first int64, count int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "insert into %s values ", t)
	for i := range int64(count) {
		if i > 0 {
			b.WriteByte(',')
		}
		n := first + i
		fmt.Fprintf(&b, `(%d,'a%d','b%d',%d,%d,%d.5,%d.25,'str%d','2026-01-01 00:00:00','{"n":%d}')`, n, n, n, n, n, n, n, n, n)
	}
	return b.String()
}

// where selects row n by its complete primary key.
func (t tableRef) where(n int64) string {
	switch t.table % len(primaryKeys) {
	case 0:
		return fmt.Sprintf("k1 = %d", n)
	case 1:
		return fmt.Sprintf("k2 = 'a%d'", n)
	case 2:
		return fmt.Sprintf("k1 = %d and k2 = 'a%d'", n, n)
	default:
		return fmt.Sprintf("k2 = 'a%d' and k3 = 'b%d'", n, n)
	}
}
