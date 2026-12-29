-- GRAPH_TABLE queries over property graphs stored in the catalog. Every graph
-- result is followed by the hand-written SQL it must equal.
drop database if exists pgq_query;
create database pgq_query;
use pgq_query;
create table employee (id bigint primary key, name varchar(32), manager_id bigint);
insert into employee values
    (1, 'Robin', 6), (2, 'Alice', 1), (3, 'Alice', 1),
    (4, 'Alice', NULL), (5, 'Alice', 99), (6, 'Dana', 7),
    (7, 'Lee', NULL), (8, 'Alice', 9), (9, 'Kim', 10),
    (10, 'Pat', 99), (11, 'Sol', 11);
create property graph org_graph
    vertex tables (employee as people key (id) label person properties (id, name))
    edge tables (employee as reports key (id)
        source key (id) references people (id)
        destination key (manager_id) references people (id)
        label reports_to no properties);

-- one hop: one row per matching walk, NULL and dangling endpoints match nothing
select * from graph_table(org_graph match (e is person where e.name = 'Alice')-[is reports_to]->(m is person) columns (m.name as manager_name)) order by manager_name;
select m.name as manager_name from employee e join employee m on m.id = e.manager_id where e.name = 'Alice' order by manager_name;

-- two and three hops
select * from graph_table(org_graph match (e is person where e.name = 'Alice')-[is reports_to]->(m1 is person)-[is reports_to]->(m2 is person) columns (m2.name as manager_name)) order by manager_name;
select m2.name as manager_name from employee e join employee m1 on m1.id = e.manager_id join employee m2 on m2.id = m1.manager_id where e.name = 'Alice' order by manager_name;
select * from graph_table(org_graph match (e is person where e.name = 'Alice')-[is reports_to]->(m1 is person)-[is reports_to]->(m2 is person)-[is reports_to]->(m3 is person) columns (m3.name as manager_name)) order by manager_name;

-- incoming and either-direction edges, a self-loop
select * from graph_table(org_graph match (m is person where m.name = 'Robin')<-[is reports_to]-(e is person) columns (e.id as id, e.name as name)) order by id;
select * from graph_table(org_graph match (a is person where a.name = 'Sol')-[is reports_to]-(b is person) columns (a.name as a_name, b.name as b_name));
select * from graph_table(org_graph match (a is person where a.id = 6)-[is reports_to]-(b is person) columns (b.name as name)) order by name;

-- a repeated variable is one element
select * from graph_table(org_graph match (a is person)-[is reports_to]->(a) columns (a.name as name));

-- graph-level WHERE, expressions, aggregates and an alias with outer SQL
select * from graph_table(org_graph match (e is person)-[is reports_to]->(m is person) where e.name <> m.name and m.id < 7 columns (concat(e.name, ' -> ', m.name) as edge)) order by edge;
select * from graph_table(org_graph match (e is person)-[is reports_to]->(m is person) columns (count(*) as edges, count(distinct m.id) as managers));
select g.manager_name, count(*) as reports from graph_table(org_graph match (e is person)-[is reports_to]->(m is person) columns (m.name as manager_name)) g group by g.manager_name order by reports desc, g.manager_name;
select e.id, g.manager_name from employee e left join graph_table(org_graph match (x is person)-[is reports_to]->(m is person) columns (x.id as id, m.name as manager_name)) g on g.id = e.id where e.id <= 5 order by e.id;

-- Derived tables and UNION expose the original implicit headings after graph binding.
select o.id, (select sum(n) from graph_table(org_graph match (a) columns ((select id from (select a.id) t) as n)) g) as total from employee o where o.id <= 2 order by o.id;
select o.id, (select sum(id) from employee) as total from employee o where o.id <= 2 order by o.id;
select * from graph_table(org_graph match (a where a.id <= 2) columns (
    (select a.id union all select 0 order by id desc limit 1) as hi,
    (select f.`a.id + 1` from (select a.id + 1) f) as n)) order by hi;

-- #36432: the derived table alias takes effect after its defining query.
select a.id, (select sum(n) from graph_table(org_graph match (a where a.id <= 2)
    columns ((select a.id from (select a.id) a) as n)) g) as total
    from employee a where a.id <= 2 order by a.id;
select a.id, (select sum(id) from employee where id <= 2) as total
    from employee a where a.id <= 2 order by a.id;
select * from graph_table(org_graph match (a)
    where exists (select 1 from (select a.id as x) a where a.x = 2) columns (a.id)) order by id;
select id from employee where id = 2 order by id;

-- The start vertex scan must preserve the implicit join key.
select distinct src from graph_table(org_graph match any shortest (a where exists (
    select 1 from (select a.id + 1) a natural join (select 2 as `a.id + 1`) d
))->*(b) columns (a.id as src)) g order by src;
select id as src from employee where id + 1 = 2 order by src;

-- A local FROM name may hide the vertex in one part of a subquery only.
create table v (id int primary key, dst int);
insert into v values (1,2), (2,1);
create property graph scope_graph vertex tables (v as n key (id) label node properties (id, dst))
    edge tables (v as r key (id) source key (id) references n (id)
        destination key (dst) references n (id) label link properties (id));
select * from graph_table(scope_graph match (a) columns ((select a.id from (select a.id) a) as n)) order by 1;
select a.id, (select sum(n) from graph_table(scope_graph match (a)
    columns ((select a.id from (select a.id) a) as n)) t) as total from v a order by 1;
select a.id, (select sum((select a.id from (select a.id) a)) from v a) as total from v a order by 1;
select * from graph_table(scope_graph match (a) columns (a.id as src,
    (select count(*) from (select a.id as x) a where a.x = 2) as n,
    (select max(b.id) from v b join v z on b.id = a.id cross join (select 7 as id) a) as joined)) order by 1;
select a.id as src, (select count(*) from (select a.id as x) a where a.x = 2) as n,
    (select max(b.id) from v b join v z on b.id = a.id cross join (select 7 as id) a) as joined from v a order by 1;
select n from graph_table(scope_graph match (a) columns (matchnum() as m,
    (select a.id from (select a.id) a) as n)) gt order by 1;
select * from graph_table(scope_graph match (a) columns (a.id as src,
    ((select id as x from v a limit 2) order by abs(x-a.id) limit 1) as n)) order by 1;
select a.id, (select sum(n) from graph_table(scope_graph match (a) columns (
    ((select id as x from v a limit 2) order by abs(x-a.id) limit 1) as n)) gt) as total from v a order by 1;
select * from graph_table(scope_graph match any shortest (a)->*(b)
    where exists (select 1 from (select a.id as x) a where a.x=1) columns (a.id as src, b.id as dst)) order by 1,2;
select a.id as src, b.id as dst from v a cross join v b where a.id=1 order by 1,2;
select * from graph_table(scope_graph match any shortest (s)-[e]->*(t)
    where s.id in (select x from (select t.id as x) t) columns (s.id as src, t.id as dst)) order by 1,2;
select id as src, id as dst from v order by 1,2;
select * from graph_table(scope_graph match any shortest (s)-[e]->*(t)
    where s.id in (select x from (select t.dst as x) t) columns (s.id as src, t.id as dst)) order by 1,2;
select s.id as src, t.id as dst from v s cross join v t
    where s.id in (select x from (select t.dst as x) t) order by 1,2;
prepare scoped from 'select * from graph_table(scope_graph match (a) columns (a.id as src, (select a.x from (select a.dst + ? as x) a where a.x > ?) as n)) order by 1';
set @delta = 1, @lo = 1;
execute scoped using @delta, @lo;
set @delta = 3, @lo = 4;
execute scoped using @delta, @lo;
deallocate prepare scoped;
-- A CTE is bound where it is declared, even when its reader is another graph.
select a.id, (select sum(n) from graph_table(scope_graph match (a) columns (
    (with c as (select a.id from (select a.id) a)
        select max(n) from graph_table(scope_graph match (b)
            columns ((select max(id) from c) as n)) u) as n)) t) as total from v a order by 1;
drop property graph scope_graph;
drop table v;

-- A predicate that needs the destination still reads the original column types.
create table typed_vertex (id int primary key, dst int, ts timestamp(6) not null,
    d date as (date(ts)) virtual, color enum('red','green'), flags set('x','y'));
insert into typed_vertex (id,dst,ts,color,flags) values
    (1,2,'2024-03-01 12:00:00','green','x'), (2,1,'2024-03-02 12:00:00','red','y');
create property graph typed_graph vertex tables (
    typed_vertex as n key (id) label node properties (id,d,color,flags),
    typed_vertex as m key (id) label other properties (id))
    edge tables (typed_vertex as r key (id) source key (id) references n (id)
        destination key (dst) references n (id) label link properties (id));
select * from graph_table(typed_graph match any shortest (s is node)->*(t)
    where s.d in (select x from (select t.d as x) t) columns (s.id as src,t.id as dst)) gt order by 1,2;
select * from graph_table(typed_graph match any shortest (s is node)->+(t)
    where s.color in (select x from (select t.color as x) t)
    columns (s.color as src,t.color as dst)) gt order by 1,2;
select * from graph_table(typed_graph match any shortest (s is node)->*(t)
    where s.flags in (select x from (select t.flags as x) t) columns (s.id as src,t.id as dst)) gt order by 1,2;
select * from graph_table(typed_graph match (t) columns (t.id as src,
    (select x from (select t.color as x) t) as c, (select y from (select t.flags as y) t) as f)) gt order by 1,2;
-- A displayed property must still have its declared type in the subquery.
select * from graph_table(typed_graph match (a is node) columns (a.id, a.color as c, a.flags as f,
    (select x from (select a.color = 2 as x) a) as is_green,
    (select x from (select a.flags + 0 as x) a) as bits)) gt order by 1;
select id, color, flags, color = 2, flags + 0 from typed_vertex order by 1;
drop property graph typed_graph;
drop table typed_vertex;

-- The graph property supplies the numeric context before the first value lookup.
create table bigint_vertex (id bigint primary key);
insert into bigint_vertex values (9007199254740993);
create property graph bigint_graph vertex tables (bigint_vertex as n key (id) label node properties (id));
prepare scoped_num from 'select * from graph_table(bigint_graph match (a) columns ((select x from (select a.id + ? as x) a) as n)) gt';
set @delta = '0.0';
execute scoped_num using @delta;
deallocate prepare scoped_num;
drop property graph bigint_graph;
drop table bigint_vertex;

-- ORDER BY and HAVING see the same direct column with or without an explicit alias.
select * from graph_table(org_graph match (a where a.id <= 2) columns (
    (select a.id order by id) as sorted_id,
    (select a.id group by a.id having id = 2) as matching_id)) order by sorted_id;
select * from graph_table(org_graph match (a where a.id <= 2) columns (
    (select a.id as id order by id) as sorted_id,
    (select a.id as id group by a.id having id = 2) as matching_id)) order by sorted_id;
select * from graph_table(org_graph match (a) columns ((select a.id + 1 order by id) as x));

-- Grouping sets copy the select list; every copy keeps the implicit heading.
select * from graph_table(org_graph match (a where a.id <= 2) columns (
    (select t.id from (select a.id group by a.id with rollup) t where t.id is not null) as x)) order by x;
select * from graph_table(org_graph match (a where a.id <= 2) columns (
    (select t.id from (select a.id as id group by a.id with rollup) t where t.id is not null) as x)) order by x;
select o.id, (select sum(n) from graph_table(org_graph match (a) columns ((select id from (select a.id group by a.id with rollup) t where id is not null) as n)) g) as total from employee o where o.id <= 2 order by o.id;
select * from graph_table(org_graph match (a where a.id <= 2) columns (
    (select a.id group by a.id with rollup order by id desc limit 1) as sorted_id,
    (select a.id group by a.id with rollup having id = 2) as matching_id,
    (select t.`a.id + 1` from (select a.id + 1 group by a.id with rollup) t where t.`a.id + 1` is not null) as n)) order by sorted_id;
select * from graph_table(org_graph match (a where a.id <= 2) columns (
    (select a.id as id group by a.id with rollup order by id desc limit 1) as sorted_id,
    (select a.id as id group by a.id with rollup having id = 2) as matching_id,
    (select t.n from (select a.id + 1 as n group by a.id with rollup) t where t.n is not null) as n)) order by sorted_id;
select * from graph_table(org_graph match (a where a.id <= 2) columns (
    (select t.id from (select a.id, row_number() over (order by a.id) as rn group by a.id with rollup order by id) t where t.id is not null) as x)) order by x;
select * from graph_table(org_graph match (a) columns ((select a.id + 1 group by a.id with rollup order by id limit 1) as x));

-- Binding clones a subquery that an ORDER BY expression refers to.
select * from graph_table(org_graph match (a where a.id <= 2) columns (
    (select (select t.id from (select a.id) t) as y order by y + 1) as x)) order by x;

-- HAVING resolves the projected column, even when the anonymous expression has the same heading.
select * from graph_table(org_graph match (a where a.id <= 2)
    where exists (select a.id + 1, t.`a.id + 1` from (select 5 as `a.id + 1`) t having `a.id + 1` = 5)
    columns (a.id)) order by id;

-- Generated slots must leave outer references visible and missing columns unresolved.
select f.graph_match, (select count(*) from graph_table(org_graph match (a) where (select graph_match) = 2 columns (1 as dummy)) g) as matches
    from (select id as graph_match from employee where id <= 2) f order by f.graph_match;
select * from graph_table(org_graph match (a) columns (a.id, (select `a.id`) as x));
select * from graph_table(org_graph match (a) columns ((select sum(n) from graph_table(org_graph match (b) columns ((select graph_match) as n)) i) as x));

-- Temporal units in an element predicate and in COLUMNS, crossing leap day.
select * from graph_table(org_graph match (a where timestampdiff(day, date '2024-02-28', date '2024-03-01') = a.id)
    columns (extract(year from date '2024-02-28') as yr, date_add(date '2024-02-28', interval a.id day) as d));

-- several labels and tables
create table company (id bigint primary key, name varchar(32));
create table owns (id bigint primary key, owner bigint, owned bigint);
insert into company values (10, 'Acme'), (11, 'Globex');
insert into owns values (1, 2, 10), (2, 3, 10), (3, 6, 11), (4, 99, 11);
create property graph ownership
    vertex tables (
        employee as person key (id) label party properties (name) label human properties (id, name),
        company as company key (id) label party properties (name) label firm properties (name))
    edge tables (owns as owns key (id)
        source key (owner) references person (id)
        destination key (owned) references company (id)
        label owns no properties);
select * from graph_table(ownership match (v is firm) columns (v.name as name)) order by name;
select * from graph_table(ownership match (v is party) columns (count(*) as parties));
select * from graph_table(ownership match (p is human)-[is owns]->(c is firm|party) columns (p.name as owner, c.name as owned)) order by owner, owned;
select * from graph_table(ownership match (c is firm)<-[is owns]-(p is human) where c.name = 'Acme' columns (p.id as id)) order by id;

-- an edge without a label, or without brackets, is any edge of the graph
create table hires (id bigint primary key, company bigint, hired bigint, since int);
insert into hires values (1, 10, 2, 2020), (2, 11, 2, 2021), (3, 10, 10, 2022);
create property graph business
    vertex tables (
        employee as person key (id) label person properties (id, name),
        company as company key (id) label company properties (id, name))
    edge tables (
        owns as owns key (id)
            source key (owner) references person (id)
            destination key (owned) references company (id)
            label owns no properties,
        hires as hires key (id)
            source key (company) references company (id)
            destination key (hired) references person (id)
            label hires properties (since));
select * from graph_table(business match (a)-[e]->(b) columns (a.name as a_name, e.since as since, b.name as b_name)) order by a_name, since, b_name;
select * from graph_table(business match (a)-[e is owns|hires]->(b) columns (a.name as a_name, e.since as since, b.name as b_name)) order by a_name, since, b_name;
select p.name as a_name, null as since, c.name as b_name from owns o join employee p on p.id = o.owner join company c on c.id = o.owned
    union all select c.name, h.since, p.name from hires h join company c on c.id = h.company join employee p on p.id = h.hired
    order by a_name, since, b_name;
select * from graph_table(business match (a)->(b) columns (a.name as a_name, b.name as b_name)) order by a_name, b_name;
select * from graph_table(business match (a)<-(b) columns (a.name as a_name, b.name as b_name)) order by a_name, b_name;
select * from graph_table(business match (a is person)-(b) columns (a.name as a_name, b.name as b_name)) order by a_name, b_name;
select * from graph_table(business match (a is person)->(c)->(a) columns (a.id as id, c.name as name)) order by id, name;
-- the same syntax on a graph with one edge table includes its self-loop once
select * from graph_table(org_graph match (a where a.name = 'Sol')-(b) columns (a.name as a_name, b.name as b_name));
-- a graph without edge tables has no match
create property graph people vertex tables (employee as person key (id) label person properties (name));
select * from graph_table(people match (a)->(b) columns (a.name as a_name, b.name as b_name));
select * from graph_table(people match (a)-[e]-(b) columns (count(*) as edges));
select * from graph_table(business match (a)-[e]->(b) columns (e.name as name));

-- several path patterns, joined on the variables they share
select * from graph_table(org_graph match (a is person)-[is reports_to]->(m is person), (b is person)-[is reports_to]->(m) where a.id < b.id columns (a.id as a_id, b.id as b_id, m.name as manager)) order by a_id, b_id;
select a.id as a_id, b.id as b_id, m.name as manager from employee a join employee m on m.id = a.manager_id join employee b on b.manager_id = m.id where a.id < b.id order by a_id, b_id;
select * from graph_table(business match (p is person)-[is owns]->(c is company), (c)-[h is hires]->(q is person) columns (p.id as owner, c.name as name, q.id as hired, h.since as since)) order by owner, hired;
select o.owner, c.name, h.hired, h.since from owns o join employee p on p.id = o.owner join company c on c.id = o.owned join hires h on h.company = c.id join employee q on q.id = h.hired order by o.owner, h.hired;
-- three edges at one vertex, which one chain can't write without repeating it
select * from graph_table(org_graph match (m where m.name = 'Robin')<-(a), (m)<-(b), (m)->(t) where a.id < b.id columns (a.id as a_id, b.id as b_id, t.name as top));
-- a cycle over two paths, and an edge variable used in both
select * from graph_table(business match (a is person)->(c), (c)->(a) columns (a.id as id, c.name as name)) order by id, name;
select * from graph_table(org_graph match (a)-[e]->(b), (c)-[e]->(d) columns (count(*) as edges));
-- both labels of one variable
select * from graph_table(ownership match (v is party), (v is human) columns (count(*) as humans));
select * from graph_table(ownership match (v is firm), (v is human) columns (v.name as name));
-- paths without a shared variable combine every match of each
select * from graph_table(business match (p is person where p.id <= 2), (c is company) columns (p.id as id, c.name as name)) order by id, name;
select * from graph_table(business match (p is person), (c is company) columns (count(*) as pairs));

-- bounded quantifiers: one row per walk of each length
select * from graph_table(org_graph match (e is person where e.name = 'Alice')-[is reports_to]->{2}(m is person) columns (e.id as id, m.name as manager)) order by id, manager;
select e.id, m2.name as manager from employee e join employee m1 on m1.id = e.manager_id join employee m2 on m2.id = m1.manager_id where e.name = 'Alice' order by e.id, manager;
select * from graph_table(org_graph match (e is person where e.id in (2, 8, 11))-[is reports_to]->{1,3}(m is person) columns (e.id as id, m.name as manager)) order by id, manager;
select e.id, m.name as manager from employee e join employee m on m.id = e.manager_id where e.id in (2, 8, 11)
    union all select e.id, m2.name from employee e join employee m1 on m1.id = e.manager_id join employee m2 on m2.id = m1.manager_id where e.id in (2, 8, 11)
    union all select e.id, m3.name from employee e join employee m1 on m1.id = e.manager_id join employee m2 on m2.id = m1.manager_id join employee m3 on m3.id = m2.manager_id where e.id in (2, 8, 11)
    order by id, manager;
-- zero edges: both ends are the same vertex
select * from graph_table(org_graph match (e is person where e.id in (2, 4))->{,1}(m is person) columns (e.id as id, m.id as manager_id)) order by id, manager_id;
-- either direction, and edges of several tables in one walk
select * from graph_table(org_graph match (a where a.name = 'Robin')-{2}(b) columns (b.id as id)) order by id;
select * from graph_table(business match (p is person where p.id = 2)->{1,3}(x) columns (x.name as name)) order by name;
-- the predicate of a quantified edge holds for every repetition
select * from graph_table(business match (c is company)-[h is hires where h.since <= 2021]->{1,2}(p) columns (c.name as name, p.id as id)) order by name, id;
-- hires leads from a company to a person: between two persons only the walk without an edge is left,
-- and the predicate is still checked
select * from graph_table(business match (a is person where a.id <= 2)-[h is hires where h.since > 2021]->{,1}(b is person) columns (a.id as a, b.id as b)) order by a;
select * from graph_table(business match (a is person)-[h is hires where sum(h.since) > 0]->{,1}(b is person) columns (a.id as a, b.id as b));
select * from graph_table(business match (a is company)-[h is hires where sum(h.since) > 0]->{,1}(b is person) columns (a.id as a, b.id as b));
select * from graph_table(business match (a is person)-[h is hires where no_such_function(h.since)]->{,1}(b is person) columns (a.id as a, b.id as b));
prepare hired from 'select * from graph_table(business match (c is company)-[h is hires where h.since <= ?]->{,2}(p) where p.id <= ? columns (c.name as name, p.id as id)) order by name, id';
set @since = 2021, @most = 9;
execute hired using @since, @most;
set @since = 1900;
execute hired using @since, @most;
deallocate prepare hired;
-- a quantified edge beside other paths
select * from graph_table(org_graph match (a is person where a.id = 2)->{1,2}(m), (m)<-(b is person where b.id = 3) columns (m.name as manager));

-- PATH_LENGTH is the number of edges of a path: fixed for a written-out path,
-- and different for each walk of a quantified one
select * from graph_table(org_graph match p = (e is person where e.id in (2, 8))->{,3}(m is person) columns (e.id as id, path_length(p) as edges, m.name as name)) order by id, edges;
select * from graph_table(org_graph match p = (a where a.id = 2)->(b)->(c), q = (a) columns (path_length(p) as p, path_length(q) as q));
select * from graph_table(org_graph match p = (e is person where e.id = 2)->{1,3}(m is person) where path_length(p) >= 2 columns (m.name as name)) order by name;
select * from graph_table(org_graph match p = (e is person)->{1,2}(m is person) columns (max(path_length(p)) as longest, sum(path_length(p)) as edges, count(*) as walks));
select * from graph_table(org_graph match p = (e is person where e.id = 2)->{1,3}(m is person) where exists (select 1 from employee x where x.id = path_length(p) + 4) columns (path_length(p) as edges, m.name as name)) order by edges;
-- the closest common manager
select a_id, b_id, name, edges from (
    select *, row_number() over (partition by a_id, b_id order by edges) as rn from graph_table(org_graph
        match p = (a is person where a.id in (2, 3))->{1,3}(m), q = (b is person where b.id = 6)->{,3}(m)
        columns (a.id as a_id, b.id as b_id, m.name as name, path_length(p) + path_length(q) as edges)) g) t where rn = 1 order by a_id;

-- prepared statements and views
prepare managers from 'select * from graph_table(org_graph match (e is person where e.name = ?)-[is reports_to]->(m is person) columns (m.name as manager_name)) order by manager_name';
set @who = 'Alice';
execute managers using @who;
set @who = 'Robin';
execute managers using @who;
deallocate prepare managers;
create view managers as select * from graph_table(org_graph match (e is person)-[is reports_to]->(m is person) columns (e.id as id, m.name as manager_name));
select * from managers where id < 4 order by id;
create view peers as select * from graph_table(org_graph match (a is person)-[is reports_to]->(m is person), (b is person)-[is reports_to]->(m) where a.id < b.id columns (a.id as a_id, b.id as b_id, m.name as manager));
select * from peers order by a_id, b_id;

-- constructs outside the supported subset are rejected by name
select * from graph_table(org_graph match (a is person)-[is reports_to]->*(b is person) columns (b.name as name));
select * from graph_table(org_graph match (a is person)-[is reports_to]->{2,}(b is person) columns (b.name as name));
select * from graph_table(org_graph match (a is person)-[is reports_to]->{1,11}(b is person) columns (b.name as name));
select * from graph_table(org_graph match (a is person)-[e is reports_to]->{1,2}(b is person) columns (count(e.id) as edges));
select * from graph_table(org_graph match p = (a is person) columns (p as name));
select * from graph_table(org_graph match (a is person)-[is nosuch]->(b is person) columns (b.name as name));
select * from graph_table(org_graph match (a is person) columns (a.nosuch as x));
select * from graph_table(nosuch match (a is person) columns (a.name as name));
select * from graph_table(employee match (a is person) columns (a.name as name));

-- a query follows the graph and its tables
alter table employee rename column name to full_name;
select * from graph_table(org_graph match (a is person where a.id = 1) columns (a.name as name));
alter table employee rename column full_name to name;
select * from graph_table(org_graph match (a is person where a.id = 1) columns (a.name as name));
update employee set manager_id = 7 where id = 2;
select * from graph_table(org_graph match (e is person where e.name = 'Alice')-[is reports_to]->(m is person) columns (m.name as manager_name)) order by manager_name;
drop property graph org_graph;
select * from graph_table(org_graph match (a is person) columns (a.name as name));
select * from managers;

drop database pgq_query;
