-- ANY SHORTEST finds one shortest path for every pair of connected vertices.
-- Without an upper bound it gives the transitive closure, also on cycles.
drop database if exists pgq_shortest;
create database pgq_shortest;
use pgq_shortest;
-- 1 -> 2 -> 3 -> 1 is a cycle, and 3 -> 4 leaves it; 4 has a self-loop;
-- 5 -> 6 is a second component with two parallel edges; 7 has no edge.
create table node (id bigint primary key, name varchar(16));
create table link (id bigint primary key, src bigint, dst bigint, weight int);
insert into node values (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e'), (6, 'f'), (7, 'g');
insert into link values (1, 1, 2, 1), (2, 2, 3, 1), (3, 3, 1, 1), (4, 3, 4, 9), (5, 4, 4, 1), (6, 5, 6, 1), (7, 5, 6, 1), (8, 7, 99, 1);
create property graph net
    vertex tables (node as node key (id) label node properties (id, name))
    edge tables (link as link key (id)
        source key (src) references node (id)
        destination key (dst) references node (id)
        label link properties (weight));

-- transitive closure with distances, and the recursive CTE it must equal
select * from graph_table(net match p = any shortest (a)->+(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;
with recursive reach (src, dst, hops) as (
    select src, dst, 1 from graph_table(net match (a)->(b) columns (a.id as src, b.id as dst)) g
    union
    select r.src, g.dst, r.hops + 1 from reach r join graph_table(net match (a)->(b) columns (a.id as src, b.id as dst)) g on g.src = r.dst where r.hops < 7
) select src, dst, min(hops) as hops from reach group by src, dst order by src, dst;
-- * also connects every vertex to itself
select * from graph_table(net match p = any shortest (a where a.id in (3, 5, 7))->*(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;
-- the vertices that reach one vertex, and connected components
select * from graph_table(net match any shortest (a where a.name = 'd')<-[is link]-+(b) columns (b.name as name)) order by name;
select id, min(peer) as component from graph_table(net match any shortest (a)-*(b) columns (a.id as id, b.id as peer)) g group by id order by id;
-- shortest cycles
select * from graph_table(net match p = any shortest (a)->+(a) columns (a.id as id, path_length(p) as hops)) order by id;
-- bounds: at least two edges can take a longer way than the shortest path
select * from graph_table(net match p = any shortest (a where a.id = 1)->{2,}(b) columns (b.id as dst, path_length(p) as hops)) order by dst;
select * from graph_table(net match p = any shortest (a where a.id = 1)->{,2}(b) columns (b.id as dst, path_length(p) as hops)) order by dst;
-- every edge of the path must pass the edge predicate
select * from graph_table(net match any shortest (a where a.id = 1)-[e where e.weight < 5]->*(b) columns (b.id as dst)) order by dst;
-- a subquery on the start vertex
select * from graph_table(net match p = any shortest (a)->+(b) where a.id in (select max(id) from node where id < 4) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by dst;
select * from graph_table(net match any shortest (a where exists (select 1 from link v where v.src = a.id and v.weight = 9))->*(b) columns (a.id as src, b.id as dst)) order by dst;
-- beside another path, in aggregates, and in the graph predicate
select * from graph_table(net match p = any shortest (a where a.id = 1)->*(b), (b)->(c where c.id = 4) columns (b.id as id, path_length(p) as hops)) order by id;
select * from graph_table(net match p = any shortest (a)->+(b) columns (count(*) as pairs, max(path_length(p)) as diameter));
select * from graph_table(net match p = any shortest (a)->*(b) where a.name = 'b' and path_length(p) >= 2 columns (b.name as name)) order by name;

-- prepared statements and views
prepare reach from 'select * from graph_table(net match p = any shortest (a where a.name = ?)->*(b) columns (b.name as name, path_length(p) as hops)) order by name';
set @who = 'b';
execute reach using @who;
set @who = 'e';
execute reach using @who;
deallocate prepare reach;
create view reachable as select * from graph_table(net match p = any shortest (a)->+(b) columns (a.name as src, b.name as dst, path_length(p) as hops));
select * from reachable where src = 'c' order by dst;

-- paths over several vertex tables
create table team (id int, region varbinary(8), primary key (id, region));
create table member (id bigint primary key, node_id bigint, team_id int, team_region varbinary(8));
insert into team values (1, 'eu'), (1, 'us');
insert into member values (1, 4, 1, 'eu'), (2, 6, 1, 'eu'), (3, 6, 1, 'us');
create property graph org
    vertex tables (
        node as node key (id) label node properties (id, name),
        team as team key (id, region) label team properties (region))
    edge tables (
        link as link key (id) source key (src) references node (id) destination key (dst) references node (id) label link no properties,
        member as member key (id) source key (node_id) references node (id) destination key (team_id, team_region) references team (id, region) label member no properties);
select * from graph_table(org match p = any shortest (a is node)->+(t is team) columns (a.name as name, t.region as region, path_length(p) as hops)) order by name, region;
-- people connected through a shared team
select * from graph_table(org match p = any shortest (a is node where a.name = 'a')-*(b is node) columns (b.name as name, path_length(p) as hops)) order by name;

-- an edge key of another type matches by SQL equality, as in an ordinary
-- pattern: 2.125 is no vertex, 2.0 is vertex 2
create table fractional (id int primary key, src double, dst double);
insert into fractional values (1, 1, 2.125), (2, 2, 3), (3, 2.5, 1);
create table integral (id int primary key, src double, dst double);
insert into integral values (1, 1, 2.0), (2, 2, 3), (3, 3.0, 1);
create property graph g_fractional
    vertex tables (node as node key (id) label node properties (id))
    edge tables (fractional as e key (id) source key (src) references node (id) destination key (dst) references node (id) label e no properties);
create property graph g_integral
    vertex tables (node as node key (id) label node properties (id))
    edge tables (integral as e key (id) source key (src) references node (id) destination key (dst) references node (id) label e no properties);
select * from graph_table(g_fractional match p = any shortest (a where a.id <= 3)-[is e]->*(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;
select a, b, min(n) as hops from graph_table(g_fractional match p = (a where a.id <= 3)-[is e]->{0,3}(b) columns (a.id as a, b.id as b, path_length(p) as n)) g group by a, b order by a, b;
select * from graph_table(g_fractional match p = any shortest (a)-[is e]-+(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;
select * from graph_table(g_integral match p = any shortest (a)-[is e]->+(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;
select * from graph_table(g_integral match p = any shortest (a where a.id <= 3)<-[is e]-*(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;

-- a search that begins with an INT edge into BIGINT vertices keeps the type of
-- the vertex key: 2147483648 is reached two edges later
create table na (id bigint primary key);
insert into na values (1);
create table nb (id bigint primary key);
insert into nb values (2), (2147483647), (2147483648);
create table narrow (id int primary key, src int, dst int);
insert into narrow values (1, 1, 2);
create table nbb (id int primary key, src bigint, dst bigint);
insert into nbb values (1, 2, 2147483647), (2, 2, 2147483648);
create property graph g_narrow
    vertex tables (na as na key (id) label na properties (id), nb as nb key (id) label nb properties (id))
    edge tables (narrow as ab key (id) source key (src) references na (id) destination key (dst) references nb (id) label e no properties,
        nbb as bb key (id) source key (src) references nb (id) destination key (dst) references nb (id) label e no properties);
select * from graph_table(g_narrow match p = any shortest (x is na)-[is e]->+(y) columns (x.id as src, y.id as dst, path_length(p) as hops)) order by src, dst;
select * from graph_table(g_narrow match p = any shortest (x is na)-[is e]->{2,3}(y) columns (x.id as src, y.id as dst, path_length(p) as hops)) order by src, dst;
select * from graph_table(g_narrow match p = any shortest (x is na)-[is e]->*(y) columns (x.id as src, y.id as dst, path_length(p) as hops)) order by src, dst;

-- a start predicate with a subquery reads the start as a pattern without a quantifier does:
-- a table of the subquery does not hide it, a name of the subquery does not reach a column
-- that is no property, and a path that no edge can take still binds it
select * from graph_table(net match any shortest (a where exists (select 1 from node as `start vertex` where a.id = 1))->*(b) columns (a.id as src, b.id as dst)) order by src, dst;
select * from graph_table(net match any shortest (a)->*(b) where exists (select 1 from node as `start vertex` where a.id = 1) columns (a.id as src, b.id as dst)) order by src, dst;
select * from graph_table(net match any shortest (a where exists (select 1 from link l where name = 'a'))->*(b) columns (a.id as src));
create table firm (id bigint primary key);
create table human (id bigint primary key);
create table owns (id bigint primary key, src bigint, dst bigint);
insert into firm values (1);
insert into human values (5);
insert into owns values (1, 5, 1);
create property graph estate
    vertex tables (firm as firm key (id) label firm properties (id), human as human key (id) label human properties (id))
    edge tables (owns as owns key (id) source key (src) references human (id) destination key (dst) references firm (id) label owns no properties);
select * from graph_table(estate match any shortest (a is firm where exists (select 1 from missing_table))-[is owns]->+(b is human) columns (a.id as src));
select * from graph_table(estate match any shortest (a is human where exists (select 1 from firm where id = 1))-[is owns]->+(b is firm) columns (a.id as src, b.id as dst));
-- beside a condition without a subquery, which still limits the search
select * from graph_table(estate match any shortest (a is firm where a.id = 1 and exists (select 1 from missing_table))-[is owns]->+(b is human) columns (a.id as src));
select * from graph_table(net match any shortest (a where a.id < 3 and exists (select 1 from node as `start vertex` where a.id = 1))->*(b) columns (a.id as src, b.id as dst)) order by src, dst;

-- a start predicate that reads the enclosing query gives each of its rows its own starts:
-- none, some or all, also two subqueries down, and for more rows than one batch holds;
-- on a chain the patterns find what plain SQL finds, where b is reachable from a if b.id >= a.id
create table chain_node (id bigint primary key);
create table chain_link (id int primary key, src bigint, dst bigint);
create table pick (k int, v bigint);
create table outer_row (id int primary key, k int);
insert into chain_node values (1), (2), (3), (4);
insert into chain_link values (1, 1, 2), (2, 2, 3), (3, 3, 4);
insert into pick values (1, 3), (2, 1), (2, 2), (5, 4);
insert into outer_row select result, case result % 4 when 0 then 0 when 1 then 1 when 2 then 2 else 9 end from generate_series(1, 8500) g;
create property graph chain
    vertex tables (chain_node as node key (id) label node properties (id))
    edge tables (chain_link as link key (id) source key (src) references node (id) destination key (dst) references node (id) label link no properties);
select o.id, o.k, (select count(*) from graph_table(chain match any shortest (a where a.id in (select v from pick p where exists (select 1 where p.k = o.k)) or exists (select 1 where o.k = 9))-[is link]->*(b) columns (a.id as a)) g) as n from outer_row o where o.id <= 4 order by o.id;
select o.id, o.k, (select count(*) from graph_table(chain match (a where a.id in (select v from pick p where exists (select 1 where p.k = o.k)) or exists (select 1 where o.k = 9))-[is link]->{0,3}(b) columns (a.id as a)) g) as n from outer_row o where o.id <= 4 order by o.id;
select k, count(*), min(n), max(n) from (select o.k, (select count(*) from graph_table(chain match any shortest (a where a.id in (select v from pick p where p.k = o.k or o.k = 9))-[is link]->*(b) columns (a.id as a, b.id as b)) g) as n from outer_row o) r group by k order by k;
select k, count(*), min(n), max(n) from (select o.k, (select count(*) from graph_table(chain match (a where a.id in (select v from pick p where p.k = o.k or o.k = 9))-[is link]->{0,3}(b) columns (a.id as a, b.id as b)) g) as n from outer_row o) r group by k order by k;
select k, count(*), min(n), max(n) from (select o.k, (select count(*) from chain_node a join chain_node b on b.id >= a.id where a.id in (select v from pick p where p.k = o.k or o.k = 9)) as n from outer_row o) r group by k order by k;
-- cte_max_recursion_depth limits recursive CTEs, not searches: from 1 the search
-- takes three rounds to reach 4, and 7 has only an edge to a missing vertex.
set @old_cte_max_recursion_depth = @@session.cte_max_recursion_depth;
set session cte_max_recursion_depth = 1;
select * from graph_table(net match p = any shortest (a where a.id in (1, 7))->*(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;
select * from graph_table(net match p = any shortest (a where a.id = 1)->{10,}(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;
with recursive r (n) as (select 1 union all select n + 1 from r where n < 3) select * from r;
set session cte_max_recursion_depth = @old_cte_max_recursion_depth;

-- the CTEs of the searches do not hide a relation of their name: a table,
-- also beside a table named like the next free name, a CTE of the query read
-- in a nested GRAPH_TABLE, or a table that does not exist
create table `any shortest 0 from node` (x int);
insert into `any shortest 0 from node` values (7);
create table `any shortest 0 from node 1` (x int);
insert into `any shortest 0 from node 1` values (8);
select count(*) as n, min(x) as x, max(y) as y from graph_table(net match any shortest (a where a.id = 1 and exists (select 1 from `any shortest 0 from node` where x = 7))->*(b) columns ((select x from `any shortest 0 from node`) as x, (select x from `ANY SHORTEST 0 FROM NODE 1`) as y)) g;
with `any shortest 0 from node` as (select 9 as x) select count(*) as n, max(x) as x from graph_table(net match any shortest (a where a.id = 1)->*(b) columns ((select max(z) from graph_table(net match (u) where exists (select 1 from `any shortest 0 from node` where x = 9) columns (u.id as z)) q) as x)) g;
drop table `any shortest 0 from node`;
drop table `any shortest 0 from node 1`;
select count(*) from graph_table(net match any shortest (a where a.id = 1)->*(b) columns ((select x from `any shortest 0 from node`) as x)) g;

-- rejected by name
select * from graph_table(net match any shortest (a)->(b) columns (b.id as id));
select * from graph_table(net match any shortest (a)->*(b)->(c) columns (c.id as id));
select * from graph_table(net match any shortest (a)->{11,}(b) columns (b.id as id));
select * from graph_table(net match any shortest (a)->{11,20}(b) columns (b.id as id));
select * from graph_table(net match any longest (a)->*(b) columns (b.id as id));
select * from graph_table(net match (a)->*(b) columns (b.id as id));

drop database pgq_shortest;
