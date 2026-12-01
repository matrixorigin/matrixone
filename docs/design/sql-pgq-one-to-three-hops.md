# One-, two- and three-hop SQL/PGQ queries in MatrixOne

## Executive summary

The first three weeks delivered the one-hop prototype. Week 1 parses and binds “Who manages each employee named Alice?” against a fixture. Week 2 executes it and benchmarks it against hand-written SQL. Week 3 creates the graph through SQL and repeats the query and benchmarks. Weeks 1–3 used an in-memory graph definition. The [weeks 6–7 catalog](sql-pgq-property-graphs.md#catalog-privileges-and-plan-lifetime) stores definitions transactionally and makes a committed graph available to other compute nodes and after restart.

Weeks 4 and 5 now execute explicit multi-hop chains through the same SQL client. Two-hop and three-hop employee queries use three and four scans respectively, including traversal down from a manager to their reports. The benchmark measured upward and downward traversals on a million reports. The benchmark steps below document those completed runs. Current work focuses on SQL/PGQ features and correctness. Quantified and shortest paths are separate work. [Multi-hop results](evidence/sql-pgq-multi-hop-benchmark.md) · [Issue #28174](https://github.com/matrixorigin/matrixone/issues/28174) · [Property graph delivery schedule](sql-pgq-property-graphs.md#delivery-schedule)

## Implementation design

### What the graph definition stores

The week 1 fixture and week 3 DDL should produce the same bound graph definition. The query binder looks it up by account, database and graph name. The two entries for `org_graph` describe the roles of the same base table.

| Element alias | Base relation and identity | Labels and exposed properties | Endpoints |
| --- | --- | --- | --- |
| `people` (vertex) | `employee`, key `(id)` | `person` exposes `name` as `VARCHAR(32)` with the column’s collation | — |
| `reports` (edge) | `employee`, key `(id)` | `reports_to` exposes no properties | Source `(id) → people(id)`. Destination `(manager_id) → people(id)`. |

In the `CREATE PROPERTY GRAPH` planner, resolve base relations through `CompilerContext.Resolve`. Record the relation and column identities, ordered key columns, property types and endpoint mappings. For a composite endpoint, zip its columns with the referenced vertex key in declaration order. Validate arity and SQL equality comparability for each pair. A nullable or dangling `manager_id` is valid metadata. The joins decide whether a particular row supplies a complete edge. [Planner dispatch](../../pkg/sql/plan/build.go) · [DDL binding](../../pkg/sql/plan/build_ddl.go)

The original single-node fixture published the complete definition to its in-memory registry after autocommit. The current implementation stores it in the database catalog. A bind error or a duplicate graph name leaves the existing definition intact. Query plans read employee rows at the statement snapshot, so a committed manager change is visible to a subsequent query. [Catalog and plan lifetime](sql-pgq-property-graphs.md#catalog-privileges-and-plan-lifetime)

### Multiple labels on a vertex or edge

Repeat the `LABEL` clause on an element table to give its rows several labels. Each clause declares the properties exposed by that label. This example uses two tables keyed by `id`, `employee(id, name, salary)` and `agency_worker(id, name)`. Both tables declare the same SQL type and collation for `name`.

```sql
CREATE PROPERTY GRAPH workforce
  VERTEX TABLES (
    employee AS staff KEY (id)
      LABEL employee PROPERTIES (name, salary AS pay)
      LABEL contractor PROPERTIES (name),
    agency_worker AS agency KEY (id)
      LABEL contractor PROPERTIES (name)
  );

SELECT * FROM GRAPH_TABLE (
  workforce MATCH (v IS contractor)
  COLUMNS (v.name AS worker, v.pay AS pay)
);
```

MatrixOne follows Oracle’s property visibility rule. The label in `MATCH` selects the eligible element tables. A property declared by any label on one of those tables can be used in `COLUMNS` or a predicate. In this example, both tables carry `contractor`. If Alice is an employee with salary 100 and Bob is an agency worker, the query returns (Alice, 100) and (Bob, `NULL`). The `NULL` has the declared type of `pay`. If no eligible table exposes the property, binding fails. Oracle demonstrates the same rule by matching `PERSON` and reading `HEIGHT` declared under `PERSON_HT`. [Oracle SQL reference, Property Reference, Example 2](https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/value-expressions-graph_table.html) · [Property binding](../../pkg/sql/plan/graph_labels.go)

Using `MATCH (v IS employee|contractor)` on this graph produces the same rows. Alice matches both alternatives and contributes once. A worker name appearing in both tables produces two rows. With `MATCH (v)`, all vertex tables are eligible.

Edge declarations use the same repeated clauses. In `-[r IS reports_to|mentors]->`, an edge carrying both labels contributes once at that hop. Two distinct edge keys between the same endpoints still contribute two matches. A repeated edge variable must identify the same edge at each occurrence, even if the occurrences use different labels. [SQL-client regression](../../pkg/tests/sqlintegration/graph_labels_test.go)

### From parsed pattern to bound columns

Add a `tree.TableExpr` variant for `GRAPH_TABLE`. Keep the graph name, first vertex, ordered hops, graph predicate and ordered `COLUMNS` expressions in the AST. Each hop carries its direction, edge pattern and destination vertex. Each element keeps its optional variable, ordered label alternatives and inline predicate. Reuse SQL expression nodes for predicates and projections. This lets the binder distinguish the `WHERE` on the starting employee from a predicate on a later manager. [MySQL grammar](../../pkg/sql/parsers/dialect/mysql/mysql_sql.y) · [Table expressions](../../pkg/sql/parsers/tree/select.go)

In `QueryBuilder.buildTable`, give the graph expression a child bind context. Resolve variables to element positions and property names to their graph-declared types. Give each scan occurrence its own binding tag. Even when every scan reads `employee`, `e.name` filters the source tag and `m.name` projects the destination tag. If several mappings are eligible and only some expose a referenced property, use a typed `NULL` in the other branches. If none expose it, return a bind error. Register a single result binding in the parent scope with the names, order and types from `COLUMNS`. The example’s outer `SELECT *` therefore returns just `manager_name`. [Query builder](../../pkg/sql/plan/query_builder.go) · [Bind context](../../pkg/sql/plan/bind_context.go)

### How a chain becomes a relational plan

Walk the bound pattern from its first vertex. At each hop, extend a candidate assignment only with an edge whose endpoint alias matches the current vertex alias and whose opposite endpoint satisfies the next vertex pattern. For an incoming arrow, exchange the edge’s source and destination mappings. Deduplicate eligible aliases at each position when a label matches more than once. If all labels are valid but no assignment connects them, return an empty relation with the declared `COLUMNS` types.

The general lowering for each complete assignment emits a `TABLE_SCAN` per occurrence and inner `JOIN` nodes with one equality per endpoint key component. Bind a shared middle vertex once. Apply the predicates and emit a `PROJECT` in `COLUMNS` order. Combine distinct assignments with `UNION ALL`. The following table shows the general three-hop SQL baseline used in week 5. Every alias in this example scans `employee`.

| Operation | Predicates or output |
| --- | --- |
| Start at `e` | `e.name = 'Alice'` |
| Join `r1`, then `m1` | `r1.id = e.id` and `m1.id = r1.manager_id` |
| Join `r2`, then `m2` | `r2.id = m1.id` and `m2.id = r2.manager_id` |
| Join `r3`, then `m3` | `r3.id = m2.id` and `m3.id = r3.manager_id` |
| Project | `m3.name AS manager_name` |

At each hop, the graph binder can share the edge scan with either endpoint. It checks that both roles refer to the same qualified base table at the statement snapshot and that the endpoint pairs compare every component of the table’s SQL-equality-compatible primary key to itself. In the employee example, sharing occurs on the employee who holds the manager ID, including when an incoming arrow puts that employee on the right. Each role retains its own property map and predicates. For the upward example the resulting join is `dst.id = src.manager_id`. A separate edge table, an unproven key or a rewritten source uses the general lowering. The SQL optimizer chooses join order and physical operators for either shape. [Graph binder](../../pkg/sql/plan/graph_table.go) · [Join ordering](../../pkg/sql/plan/join_order.go) · [Build-side selection](../../pkg/sql/plan/stats.go)

### Identity, multiplicity and failure handling

| Case | Planner rule | Regression check |
| --- | --- | --- |
| Repeated variable | Require the same element alias and equality of every key component at each occurrence. Distinct variables may bind the same element. | A three-hop path ending at its starting variable matches Sol’s self-loop once. It returns zero rows for the acyclic Alice chain. |
| Either-direction edge | Generate both orientations. Suppress the reverse orientation for that occurrence only when both endpoints are the same vertex by alias and full key. | Two different self-loop edge keys on one vertex yield two rows, even when both project the same name. |
| Incomplete endpoint | Use ordinary inner-join equality on each traversed endpoint. A terminal vertex’s own outgoing edge is relevant only if another hop uses it. | Pat appears at hop two. Pat’s missing manager contributes zero matches at hop three. |
| Too many table assignments | Count attempted extensions, completed branches and emitted plan nodes per statement. Check cancellation and charge each budget before allocating the next item. On failure, discard the partial plan and report the limiting budget or cancellation. | With two valid assignments, a branch budget of two succeeds and a budget of one fails. A later query in the same session can plan normally. |

The query builder returns the root of the relational plan to the enclosing `SELECT`. The SQL compiler and runner execute the resulting scans and joins. High fan-out can produce many rows even with one table assignment. An eligible hash join can partition and spill under memory pressure. If a partition still cannot fit, propagate the SQL execution error and use the operator’s normal cleanup path. At benchmark time, use the actual plan and intermediate row counts to distinguish an extra scan from a large join result. [Join compilation](../../pkg/sql/compile/compile.go) · [Join spill](../../pkg/sql/colexec/spillutil/join_spill.go)

## Week 1 — Parse and bind the one-hop query

1. **Set up the fixture.** Create the following table in the prototype database. In the test server’s planner setup, register an in-memory definition of `org_graph` for that database. The vertex label `person` maps to `employee`, keyed by `id`, and exposes `name`. The edge label `reports_to` also maps to `employee`, keyed by `id`. Its source is `id` and its destination is `manager_id`, both referencing `person.id`.

   ```sql
   CREATE TABLE employee (id BIGINT PRIMARY KEY, name VARCHAR(32), manager_id BIGINT);
   INSERT INTO employee VALUES
       (1, 'Robin', NULL), (2, 'Alice', 1), (3, 'Alice', 1),
       (4, 'Alice', NULL), (5, 'Alice', 99);
   ```

2. **Parse the client query.** Extend `table_factor` to accept `GRAPH_TABLE` without a table alias. Represent the path as an initial vertex followed by an ordered list of edge and vertex pairs. Check that the parser attaches the inline `WHERE` to vertex `e`, records the anonymous outgoing edge labeled `reports_to`, and preserves the `COLUMNS` projection. [MySQL grammar](../../pkg/sql/parsers/dialect/mysql/mysql_sql.y) · [Table expression types](../../pkg/sql/parsers/tree/select.go)

   ```sql
   SELECT * FROM GRAPH_TABLE (
     org_graph
     MATCH (e IS person WHERE e.name = 'Alice')
           -[IS reports_to]->(m IS person)
     COLUMNS (m.name AS manager_name)
   );
   ```

3. **Bind names and endpoints.** In `QueryBuilder.buildTable`, resolve the graph in the current database and bind `e` and `m` in a child scope. Give the anonymous edge a private scan alias (`r` in the SQL baseline). Bind `e.id = r.id` and `r.manager_id = m.id` from the endpoint mapping. Bind the inline filter to the employee and the projection to the manager. Verify that the outer `SELECT *` expands to exactly one `VARCHAR(32)` column named `manager_name`. An unknown edge label or property must fail during binding. [Query builder](../../pkg/sql/plan/query_builder.go)

## Week 2 — Plan and execute

4. **Build the relational plan.** Lower the bound expression directly to ordinary scans, inner joins, a filter and a projection. Let the existing optimizer choose join order and physical operators. The first SQL baseline follows both endpoint mappings explicitly. The second matches the graph-specific lowering for this fixture and reads the manager ID directly from the employee row.

   ```sql
   -- Three aliases: source vertex, edge, destination vertex.
   SELECT m.name AS manager_name
   FROM employee AS e
   JOIN employee AS r ON r.id = e.id
   JOIN employee AS m ON r.manager_id = m.id
   WHERE e.name = 'Alice';

   -- Two aliases: direct employee-to-manager join.
   SELECT m.name AS manager_name
   FROM employee AS e
   JOIN employee AS m ON m.id = e.manager_id
   WHERE e.name = 'Alice';
   ```

5. **Execute through the SQL client.** Run the graph query and both baselines against the fixture on one MatrixOne compute node. Each must return exactly two rows, both `Robin`. The Alice with a NULL manager and the Alice referencing missing ID 99 contribute zero rows. Save the graph query’s `EXPLAIN` output and rerun the result check with the filter changed to `'Robin'`. All three queries must then return zero rows. This catches a reversed edge.

### Benchmark the one-hop query

6. **Load repeatable data.** In a fresh benchmark database, create the same `employee` table and register the same graph mapping. Insert two managers and one million reports. Use `'Alice'` for the selective query and `'Staff'` for the broad query. Both exercise a skewed manager key.

   ```sql
   INSERT INTO employee VALUES (1, 'Robin', NULL), (2, 'Dana', NULL);
   INSERT INTO employee
   SELECT result + 2,
          CASE WHEN MOD(result, 1001) = 0 THEN 'Alice' ELSE 'Staff' END,
          CASE WHEN MOD(result, 10) < 9 THEN 1 ELSE 2 END
   FROM generate_series(1, 1000000) g;
   ```

7. **Check results before timing.** For each filter, run all three queries and tally the returned names. For `Alice`, expect 899 Robin and 100 Dana. For `Staff`, expect 899,101 Robin and 99,900 Dana. Time the original queries with the client consuming all rows.

8. **Measure and compare.** Use one compute node and one client on the same read-only dataset. Record the MatrixOne revision, hardware and settings. Warm each query form three times, then run nine measured rounds per filter, rotating which form goes first. Keep the data cache warm and force fresh planning for all three forms. Report median build-plan time, execution wall time around the compiled plan’s `Run` call, and client elapsed time through the last row. Capture `EXPLAIN PHYPLAN ANALYZE` separately for scan counts, join order and operator row counts. [Plan-stage timing](../../pkg/sql/models/show_phyplan.go) · [Execution boundary](../../pkg/sql/compile/compile2.go)

   Report one row per filter and query form. Compare the graph query with the SQL baseline that has the same physical plan to measure planning overhead. Compare the two SQL baselines to measure the cost of the extra employee scan and join, if they survive optimization. Keep the week 2 results and plans for the week 3 comparison. [Release performance criteria](sql-pgq-property-graphs.md#performance-acceptance)

   The initial week 2 run captured the three-scan graph plan. With source scan reuse, the employee graph query uses two scans and one join for both filters. [Measured results and reproduction command](evidence/sql-pgq-one-hop-benchmark.md) · [Plans with source scan reuse](evidence/sql-pgq-one-hop-source-reuse-plans.txt.gz)

## Week 3 — Define the graph in SQL and bind it to the base table

9. **Parse and bind the graph definition.** Implement the `CREATE PROPERTY GRAPH` form below. Resolve both element aliases to the current database’s `employee` table. Check that each element key is the declared primary key, each endpoint references the vertex key with compatible column types, and the exposed property `name` exists. On success, register the bound definition in memory under the test account and database. An invalid destination column must produce a DDL error and leave the graph name available for a corrected statement. [Graph DDL examples](https://github.com/postgres/postgres/blob/REL_19_BETA3/src/test/regress/sql/create_property_graph.sql)

   ```sql
   CREATE PROPERTY GRAPH org_graph
       VERTEX TABLES (
           employee AS people KEY (id) LABEL person PROPERTIES (name)
       )
       EDGE TABLES (
           employee AS reports KEY (id)
               SOURCE KEY (id) REFERENCES people (id)
               DESTINATION KEY (manager_id) REFERENCES people (id)
               LABEL reports_to NO PROPERTIES
       );
   ```

10. **Verify the DDL-to-query path through one SQL client.** Start with an empty graph registry. Run the week 1 table setup, the graph DDL above and the original `GRAPH_TABLE` query. The query binder must resolve `org_graph` from the newly registered definition, and the result must again be two `Robin` rows. Create a second graph with the source and destination columns swapped. Query that graph with the filter `e.name = 'Robin'` and expect two `Alice` rows. This verifies that the declared endpoints control traversal direction.

11. **Benchmark the SQL-defined graph.** In a fresh benchmark database, create the table and graph through SQL, load the week 2 dataset and repeat steps 7–8. Keep graph creation outside the timed queries. Deliver the create-and-query regression together with result counts, plans and median planning and execution times for both filters and all three query forms.

The original single-CN prototype supported the DDL above in autocommit. The SQL-client regression returned two Robin rows for the forward graph and two Alice rows for the reversed graph. After one Alice’s manager was cleared, the reversed graph returned one Alice. That prototype kept definitions in CN memory until shutdown. Catalog-backed DDL now supports explicit transactions and preserves account and database-incarnation scoping. Week 3 used one table per label. The multi-hop binder also accepts multiple tables sharing a label when they expose the same property names and declared types. The MySQL dialect rejects `EXPLAIN CREATE PROPERTY GRAPH` at parse time. [Create-and-query regression](../../pkg/tests/sqlintegration/graph_table_test.go) · [Week 3 benchmarks and plans](evidence/sql-pgq-one-hop-benchmark.md#week-3-results-with-sql-created-graphs)

## Week 4 — Execute and benchmark two hops

12. **Extend the small fixture.** In the week 3 correctness database, give Robin a manager and add a second reporting chain. Two Alices now follow Robin → Dana → Lee. A third follows Kim → Pat, whose manager ID 99 has no matching employee.

    ```sql
    INSERT INTO employee VALUES
        (6, 'Dana', 7), (7, 'Lee', NULL),
        (8, 'Alice', 9), (9, 'Kim', 10), (10, 'Pat', 99);
    UPDATE employee SET manager_id = 6 WHERE id = 1;
    ```

13. **Bind and plan a chain.** Extend the parser to accept successive edge and vertex pairs. For each pair, bind the source to the preceding vertex, resolve the edge endpoints from the week 3 graph definition, and introduce the destination. Reuse the middle vertex binding across adjacent hops. Emit the two endpoint equalities per hop and pass the resulting inner joins to the existing optimizer. Apply the one-hop source scan reuse proof independently at each hop. For a directed chain of `h` hops with distinct variables and one mapping per position, plan `h + 1` vertex scans plus one edge scan for each hop that needs its own relation. The planned two-hop employee query should use three scans and two joins.

14. **Execute through SQL and compare complete results.** Run both queries below. Each must return `Dana` twice and `Pat` once. A vertex with a missing manager still matches when it is the last vertex of the requested path.

    ```sql
    SELECT * FROM GRAPH_TABLE (
      org_graph
      MATCH (e IS person WHERE e.name = 'Alice')
            -[IS reports_to]->(m1 IS person)
            -[IS reports_to]->(m2 IS person)
      COLUMNS (m2.name AS manager_name)
    );

    SELECT m2.name AS manager_name
    FROM employee AS e
    JOIN employee AS m1 ON m1.id = e.manager_id
    JOIN employee AS m2 ON m2.id = m1.manager_id
    WHERE e.name = 'Alice';
    ```

15. **Benchmark two hops.** In the separate million-report database, add two intermediate managers and a common top manager. Create the second graph from step 10 in this database as well, swapping its source and destination keys. Run the two-hop cases in the benchmark table below and retain the plans for week 5.

    ```sql
    INSERT INTO employee VALUES
        (1000003, 'Kim', 1000005), (1000004, 'Pat', 1000005),
        (1000005, 'Lee', NULL);
    UPDATE employee SET manager_id = 1000003 WHERE id = 1;
    UPDATE employee SET manager_id = 1000004 WHERE id = 2;
    ```

## Week 5 — Verify and benchmark three hops

16. **Execute the third hop through the same planner.** On the small fixture from step 12, run both queries below. Each must return exactly two `Lee` rows. The Alice whose second-hop manager is Pat drops out because the third edge has no destination. This case catches both premature endpoint filtering at two hops and an incomplete join at three.

    ```sql
    SELECT * FROM GRAPH_TABLE (
      org_graph
      MATCH (e IS person WHERE e.name = 'Alice')
            -[IS reports_to]->(m1 IS person)
            -[IS reports_to]->(m2 IS person)
            -[IS reports_to]->(m3 IS person)
      COLUMNS (m3.name AS manager_name)
    );

    SELECT m3.name AS manager_name
    FROM employee AS e
    JOIN employee AS m1 ON m1.id = e.manager_id
    JOIN employee AS m2 ON m2.id = m1.manager_id
    JOIN employee AS m3 ON m3.id = m2.manager_id
    WHERE e.name = 'Alice';
    ```

17. **Check repeated elements and planning limits.** Add one employee named `Sol` who manages themself. Starting from Sol, three outgoing hops must return Sol once, reusing the same edge on all three hops. Repeat with the first vertex variable reused at the final position to check identity. On the acyclic Alice fixture that repeated-variable pattern must return zero rows. For a label shared by multiple edge tables, enumerate only endpoint-compatible assignments and check the branch budget before emitting each plan branch. Exercise the over-budget diagnostic and cancellation during enumeration. [Planning budgets and acceptance cases](sql-pgq-property-graphs.md#sqlpgq-acceptance-cases)

18. **Benchmark three hops and compare with two.** Use the step 15 database for both lengths. For the downward cases, run the outgoing pattern on the second graph from step 10, with the endpoint mapping reversed. The corresponding direct SQL join for each downward step is `child.manager_id = parent.id`. In week 5 also run incoming arrows on the original graph and verify the same results.

    | Hops | Starting filter | Direction | Expected last-vertex names and multiplicities |
    | ---: | --- | --- | --- |
    | 2 | Alice | Up to managers | Kim × 899, Pat × 100 |
    | 2 | Staff | Up to managers | Kim × 899,101, Pat × 99,900 |
    | 2 | Kim | Down to reports | Alice × 899, Staff × 899,101 |
    | 3 | Alice | Up to managers | Lee × 999 |
    | 3 | Staff | Up to managers | Lee × 999,001 |
    | 3 | Lee | Down to reports | Alice × 999, Staff × 999,001 |

    Apply the step 8 timing protocol to each case. Compare the graph query with the direct SQL join chain and with SQL that follows both endpoint predicates for every edge. For an upward hop the latter joins `edge.id = source.id` and `destination.id = edge.manager_id`. Swap the endpoints for a downward hop. This gives five logical scan aliases at two hops and seven at three. Before timing, compare the full frequency of every projected value at the same snapshot. Report median planning, execution and client times, peak memory, scanned and intermediate rows, and the observed join order. The week 5 deliverable is the set of plans and measurements for all three lengths.


### Implemented multi-hop behavior

Each hop may be outgoing (`-[IS reports_to]->`), incoming (`<-[IS reports_to]-`), or either-direction (`-[IS reports_to]-`). Directions can be mixed in one pattern. A repeated variable requires the same element alias and every component of its key. Distinct variables can match the same element. The SQL regressions exercise composite keys, parallel edges, self-loops, disconnected labels and a four-hop walk. [SQL-client regressions](../../pkg/tests/sqlintegration/graph_chain_test.go)

The planner resolves label alternatives to distinct element aliases before enumerating connected assignments. It uses `UNION ALL` across assignments. Each query builder starts with budgets of 4,096 candidate inspections (including label alternatives, starting vertices and hop extensions), 256 completed assignments, and 8,192 graph-generated relational nodes. Each branch reserves space for the general scan-and-join shape before lowering. Cancellation and budget errors discard the partial expansion. [Planner](../../pkg/sql/plan/graph_pattern.go) · [Budget and cancellation tests](../../pkg/sql/plan/graph_table_test.go)

All six million-report workloads matched the direct SQL and separate-edge SQL baselines. The two- and three-hop report includes execution and client timings, peak memory, scan and intermediate row counts, and join order. [Benchmark results](evidence/sql-pgq-multi-hop-benchmark.md)
