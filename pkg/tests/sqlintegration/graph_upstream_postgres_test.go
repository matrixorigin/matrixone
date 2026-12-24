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

package sqlintegration

import "testing"

// PostgreSQL 19 Beta 3, src/test/regress/sql/graph_table.sql and
// expected/graph_table.out (tag REL_19_BETA3; PostgreSQL License). Line
// numbers refer to graph_table.sql. The expected rows are PostgreSQL's
// recorded output unless a note says otherwise.
//
// Not ported, with the reason:
//   - 99 COPY: PostgreSQL-only statement.
//   - 411-415, 420-450: duplicate element keys in e3_3, COLLATE "C" and the
//     expression-defined properties of graph g2 over the same tables.
//   - 452-483: prepared statements across ALTER PROPERTY GRAPH (future work).
//   - 512-521: temporary property graph DDL.
//   - 543-590: views over GRAPH_TABLE and views as element tables.
//   - 592-609, 619: PL/pgSQL functions.
//   - 628-629: FOR UPDATE on GRAPH_TABLE.

var pgMyshopSetup = []string{
	"create table products (product_no int primary key, name varchar(32), price decimal(10,0))",
	"create table customers (customer_id int primary key, name varchar(32), address varchar(32))",
	// node_id and list_type store the properties of label lists, which the
	// upstream graph defines as order_id AS node_id and 'order'::varchar(10).
	"create table orders (order_id int primary key, ordered_when date, node_id int, list_type varchar(10))",
	"create table wishlists (wishlist_id int primary key, wishlist_name varchar(32), node_id int, list_type varchar(10))",
	// link_id stores the renamed property of labels list_items and cust_lists.
	"create table order_items (order_items_id int primary key, order_id int, product_no int, quantity int, link_id int)",
	"create table wishlist_items (wishlist_items_id int primary key, wishlist_id int, product_no int, link_id int)",
	"create table customer_orders (customer_orders_id int primary key, customer_id int, order_id int, link_id int)",
	"create table customer_wishlists (customer_wishlist_id int primary key, customer_id int, wishlist_id int, link_id int)",
	"insert into products values (1, 'product1', 10), (2, 'product2', 20), (3, 'product3', 30)",
	"insert into customers values (1, 'customer1', 'US'), (2, 'customer2', 'CA'), (3, 'customer3', 'GL')",
	"insert into orders values (1, '2024-01-01', 1, 'order'), (2, '2024-01-02', 2, 'order'), (3, '2024-01-03', 3, 'order')",
	"insert into wishlists values (1, 'wishlist1', 1, 'wishlist'), (2, 'wishlist2', 2, 'wishlist'), (3, 'wishlist3', 3, 'wishlist')",
	"insert into order_items values (1, 1, 1, 5, 1), (2, 1, 2, 10, 1), (3, 2, 1, 7, 2)",
	"insert into customer_orders values (1, 1, 1, 1), (2, 2, 2, 2)",
	"insert into customer_wishlists values (1, 2, 3, 3), (2, 3, 1, 1), (3, 3, 2, 2)",
	"insert into wishlist_items values (1, 1, 2, 1), (2, 1, 3, 1), (3, 2, 1, 2), (4, 3, 1, 3)",
	"create table x1 (a int, address varchar(16), flag bool)",
	"insert into x1 values (1, 'one', true), (2, 'two', false)",
}

const pgMyshopDecl = `CREATE PROPERTY GRAPH myshop
	VERTEX TABLES (
		products AS products KEY (product_no) LABEL products PROPERTIES (product_no, name, price),
		customers AS customers KEY (customer_id) LABEL customers PROPERTIES (customer_id, name, address),
		orders AS orders KEY (order_id) LABEL orders PROPERTIES (order_id, ordered_when)
			LABEL lists PROPERTIES (node_id, list_type),
		wishlists AS wishlists KEY (wishlist_id) LABEL wishlists PROPERTIES (wishlist_id, wishlist_name)
			LABEL lists PROPERTIES (node_id, list_type))
	EDGE TABLES (
		order_items AS order_items KEY (order_items_id)
			SOURCE KEY (order_id) REFERENCES orders (order_id)
			DESTINATION KEY (product_no) REFERENCES products (product_no)
			LABEL order_items PROPERTIES (order_items_id, order_id, product_no, quantity)
			LABEL list_items PROPERTIES (link_id, product_no),
		wishlist_items AS wishlist_items KEY (wishlist_items_id)
			SOURCE KEY (wishlist_id) REFERENCES wishlists (wishlist_id)
			DESTINATION KEY (product_no) REFERENCES products (product_no)
			LABEL wishlist_items PROPERTIES (wishlist_items_id, wishlist_id, product_no)
			LABEL list_items PROPERTIES (link_id, product_no),
		customer_orders AS customer_orders KEY (customer_orders_id)
			SOURCE KEY (customer_id) REFERENCES customers (customer_id)
			DESTINATION KEY (order_id) REFERENCES orders (order_id)
			LABEL customer_orders PROPERTIES (customer_orders_id, customer_id, order_id)
			LABEL cust_lists PROPERTIES (customer_id, link_id),
		customer_wishlists AS customer_wishlists KEY (customer_wishlist_id)
			SOURCE KEY (customer_id) REFERENCES customers (customer_id)
			DESTINATION KEY (wishlist_id) REFERENCES wishlists (wishlist_id)
			LABEL customer_wishlists PROPERTIES (customer_wishlist_id, customer_id, wishlist_id)
			LABEL cust_lists PROPERTIES (customer_id, link_id))`

var pgCustomerLists = []string{
	"customer1|product1|order", "customer1|product2|order", "customer2|product1|order",
	"customer2|product1|wishlist", "customer3|product1|wishlist", "customer3|product2|wishlist", "customer3|product3|wishlist",
}

var pgMyshopCases = []upstreamGraphCase{
	{ref: "86", sql: "SELECT customer_name FROM GRAPH_TABLE (xxx MATCH (c IS customers WHERE c.address = 'US')-[IS customer_orders]->(o IS orders) COLUMNS (c.name AS customer_name))", err: "unknown property graph pgq_pg_myshop.xxx"},
	{ref: "87", sql: "SELECT customer_name FROM GRAPH_TABLE (customers MATCH (c IS customers WHERE c.address = 'US')-[IS customer_orders]->(o IS orders) COLUMNS (c.name AS customer_name))", err: "unknown property graph pgq_pg_myshop.customers", note: "a table named instead of pg_class"},
	{ref: "88", sql: "SELECT customer_name FROM GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.address = 'US')-[IS customer_orders]->(o IS orders) COLUMNS (cx.name AS customer_name))", err: "unknown graph variable cx"},
	{ref: "89", sql: "SELECT customer_name FROM GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.address = 'US')-[IS customer_orders]->(o IS orders) COLUMNS (c.namex AS customer_name))", err: "unknown graph property c.namex"},
	{ref: "90", sql: "SELECT customer_name FROM GRAPH_TABLE (myshop MATCH (c IS customers|employees WHERE c.address = 'US')-[IS customer_orders]->(o IS orders) COLUMNS (c.name AS customer_name))", err: "unknown vertex label employees"},
	{ref: "91", sql: "SELECT customer_name FROM GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.address = 'US')-[IS customer_orders] COLUMNS (c.name AS customer_name))", err: "syntax error"},
	{ref: "92", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers), (o IS orders) COLUMNS (c.name AS customer_name))",
		want: []string{"customer1", "customer1", "customer1", "customer2", "customer2", "customer2", "customer3", "customer3", "customer3"},
		note: "deviation: PostgreSQL rejects several path patterns; paths that share no variable combine every match of each"},
	{ref: "93", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH COLUMNS (1 AS col))", err: "syntax error"},
	{ref: "94", sql: "SELECT customer_name FROM GRAPH_TABLE (myshop MATCH (c IS customers)->{1,2}(o IS orders) COLUMNS (c.name AS customer_name))",
		want: []string{"customer1", "customer2"}, note: "deviation: PostgreSQL rejects quantifiers; no walk of two edges ends at an order"},
	{ref: "95", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH ((c IS customers)->(o IS orders)) COLUMNS (c.name))", err: "syntax error"},
	{ref: "98", sql: "SELECT * FROM myshop", err: "myshop", note: "a graph is not a table"},
	{ref: "100", sql: "INSERT INTO myshop VALUES (1)", err: "myshop", note: "a graph is not a table"},
	{ref: "136", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers) COLUMNS (c.name))",
		want: []string{"customer1", "customer2", "customer3"}},
	{ref: "138", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers) COLUMNS (c.name, 'unknown-literal' AS unknown_col, NULL AS null_col))",
		want: []string{"customer1|unknown-literal|NULL", "customer2|unknown-literal|NULL", "customer3|unknown-literal|NULL"}, note: "pg_typeof columns dropped"},
	{ref: "139", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.address = 'US')-[IS customer_orders]->(o IS orders) COLUMNS (c.name))",
		want: []string{"customer1"}},
	{ref: "141", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.address = 'US')-[]->(o IS orders) COLUMNS (c.name AS customer_name))",
		want: []string{"customer1"}},
	{ref: "142", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers)-[co IS customer_orders]->(o IS orders WHERE o.ordered_when = date '2024-01-02') COLUMNS (c.name, c.address))",
		want: []string{"customer2|CA"}},
	{ref: "143", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (o IS orders)-[IS customer_orders]->(c IS customers) COLUMNS (c.name, o.ordered_when))"},
	{ref: "144", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (o IS orders)<-[IS customer_orders]-(c IS customers) COLUMNS (c.name, o.ordered_when))",
		want: []string{"customer1|2024-01-01", "customer2|2024-01-02"}},
	{ref: "146", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH ( o IS orders ) <- [ IS customer_orders ] - (c IS customers) COLUMNS ( c.name, o.ordered_when))",
		want: []string{"customer1|2024-01-01", "customer2|2024-01-02"}},
	{ref: "147", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers)-[IS cust_lists]->(l IS lists)-[ IS list_items]->(p IS products) COLUMNS (c.name AS customer_name, p.name AS product_name, l.list_type)) ORDER BY customer_name, product_name, list_type",
		want: pgCustomerLists, ordered: true},
	{ref: "149", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers)-[IS customer_orders | customer_wishlists ]->(l IS orders | wishlists)-[ IS list_items]->(p IS products) COLUMNS (c.name AS customer_name, p.name AS product_name)) ORDER BY customer_name, product_name",
		want: []string{"customer1|product1", "customer1|product2", "customer2|product1", "customer2|product1", "customer3|product1", "customer3|product2", "customer3|product3"}, ordered: true},
	{ref: "151", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers)-[IS customer_orders | customer_wishlists ]->(l IS orders | wishlists)-[ IS list_items]->(p IS products) COLUMNS (c.name AS customer_name, p.name AS product_name, l.list_type)) ORDER BY 1, 2, 3",
		want: pgCustomerLists, ordered: true,
		note: "deviation: PostgreSQL rejects l.list_type because label lists is not in the label expression; MatrixOne, like Oracle, reads any property of the matched element table"},
	{ref: "153", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers)->(o IS orders) COLUMNS (c.name AS name, o.ordered_when AS ordered_when)) ORDER BY 1",
		want: []string{"customer1|2024-01-01", "customer2|2024-01-02"}, ordered: true},
	{ref: "161", sql: "SELECT * FROM x1, GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.address = 'US' AND c.customer_id = x1.a)-[IS customer_orders]->(o IS orders) COLUMNS (c.name AS customer_name, c.customer_id AS cid))",
		err: "unknown graph variable x1", note: "lateral references are outside the subset"},
	{ref: "162", sql: "SELECT x1.a, g.* FROM x1, GRAPH_TABLE (myshop MATCH (x1 IS customers WHERE x1.address = 'US')-[IS customer_orders]->(o IS orders) COLUMNS (x1.name AS customer_name, x1.customer_id AS cid, o.order_id)) g",
		want: []string{"1|customer1|1|1", "2|customer1|1|1"}},
	{ref: "164", sql: "SELECT * FROM x1, GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.customer_id = x1.a) WHERE x1.flag COLUMNS (c.name AS customer_name))",
		err: "unknown graph variable x1", note: "lateral references are outside the subset"},
	{ref: "167", sql: "SELECT x1.a, g.* FROM x1, GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.customer_id = x1.a)-[IS customer_orders | customer_wishlists]->(l IS lists)-[IS list_items]->(p IS products) COLUMNS (x1.a AS outer_id, c.name AS customer_name, p.name AS product_name, l.list_type)) g ORDER BY 1, 3, 4, 5",
		err: "unknown graph variable x1", note: "lateral references are outside the subset"},
	{ref: "173", sql: "SELECT x1.a, g.* FROM x1, GRAPH_TABLE (myshop MATCH (x1 IS customers)-[IS customer_orders]->(o IS orders WHERE o.order_id = x1.a) COLUMNS (x1.name AS customer_name, x1.customer_id AS cid, o.order_id)) g",
		err: "another element's variable x1"},
	{ref: "174", sql: "SELECT x1.a, g.* FROM x1, GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.address = 'US' AND c.customer_id = x1.a)-[IS customer_orders]->(x1 IS orders) COLUMNS (c.name AS customer_name, c.customer_id AS cid, x1.order_id)) g",
		err: "another element's variable x1"},
	{ref: "306", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.address = 'US')-[IS customer_orders]->(o IS orders) COLUMNS (c.*))", err: "all-properties"},
	{ref: "308", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers WHERE c.* IS NOT NULL)-[IS customer_orders]->(o IS orders) COLUMNS (c.name))", err: "syntax error", note: "c.* is not an expression in MatrixOne"},
	{ref: "310", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers) COLUMNS (count(*) AS num))", want: []string{"3"},
		note: "deviation: PostgreSQL rejects aggregates in COLUMNS; MatrixOne evaluates COLUMNS over every match, as a SELECT list without GROUP BY"},
	{ref: "311", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers) COLUMNS (row_number() OVER () AS rn))", want: []string{"1", "2", "3"},
		note: "deviation: PostgreSQL rejects window functions in COLUMNS; MatrixOne evaluates them over every match"},
	{ref: "312", sql: "SELECT * FROM GRAPH_TABLE (myshop MATCH (c IS customers) COLUMNS (generate_series(1, 2) AS gs))", err: "generate_series",
		note: "MatrixOne has no set-returning function in scalar position"},
	{ref: "612", sql: "SELECT * FROM customers co, GRAPH_TABLE (myshop MATCH (cg IS customers WHERE cg.address = co.address)-[IS customer_orders]->(o IS orders) COLUMNS (cg.name AS customer_name)) WHERE co.customer_id = 1",
		err: "unknown graph variable co", note: "lateral reference; myshop replaces the view-based myshop2"},
	{ref: "615", sql: "SELECT * FROM customers co WHERE co.customer_id = (SELECT customer_id FROM GRAPH_TABLE (myshop MATCH (cg IS customers WHERE cg.address = 'US')-[IS customer_orders]->(o IS orders) COLUMNS (cg.customer_id)))",
		want: []string{"1|customer1|US"}, note: "myshop replaces the view-based myshop2"},
}

func TestGraphUpstreamPostgresMyshop(t *testing.T) {
	runUpstreamGraphSuite(t, "pgq_pg_myshop", []upstreamGraphStep{{setup: pgMyshopSetup, graphs: []string{pgMyshopDecl}, cases: pgMyshopCases}})
}
