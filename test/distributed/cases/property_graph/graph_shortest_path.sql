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
select count(*) as n, count(distinct src) as starts, max(src) as last_src, max(dst) as last_dst, max(hops) as longest from graph_table(net match p = any shortest (a)->+(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) g;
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
-- a table or CTE a start condition's subquery declares does not hide the start
select * from graph_table(net match p = any shortest (a where exists (select 1 from node as `start vertex` where a.id = 1))->*(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;
select * from graph_table(net match p = any shortest (a where exists (with `start vertex` as (select 1 as id) select 1 from `start vertex` where a.id = `start vertex`.id))->*(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;
select * from graph_table(net match p = any shortest (a where exists (select 1 from node as `start vertex` where `start vertex 1`.id = 1))->*(b) columns (a.id as src, b.id as dst, path_length(p) as hops)) order by src, dst;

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

-- conditions of the graph predicate over several searches: on one start,
-- on none, and with a function that can change between calls
select * from graph_table(net match p = any shortest (a)->+(b), q = any shortest (c)->+(d) where a.id = 1 and c.id = 5 and 2 > 1 and b.id <> 3 columns (b.id as b, d.id as d, path_length(p) as hops)) order by b, d;
select * from graph_table(net match p = any shortest (a)->+(b), q = any shortest (c)->+(d) where a.id = 1 and c.id = 5 and 1 = 0 columns (b.id as b, d.id as d)) order by b, d;
select * from graph_table(net match p = any shortest (a)->+(b), q = any shortest (c)->+(d) where a.id = 1 and rand() < 2 and c.id = 5 columns (b.id as b, d.id as d)) order by b, d;
select * from graph_table(net match any shortest ()->+(b) where 2 > 1 and b.id > 5 columns (b.id as b)) order by b;
-- a false condition stops a search before a condition on its start that
-- would fail, in either order
select count(*) from graph_table(net match any shortest (a)->*(b) where 1 = 0 and a.id + 9223372036854775807 > 0 columns (a.id as x)) g;
select count(*) from graph_table(net match any shortest (a)->*(b) where null and a.id + 9223372036854775807 > 0 columns (a.id as x)) g;
select count(*) from graph_table(net match any shortest (a)->*(b) where rand() < 0 and (a.id + 9223372036854775807 > 0 or rand() < 0) columns (a.id as x)) g;
select count(*) from graph_table(net match any shortest (a)->*(b) where a.id + 9223372036854775807 > 0 and 1 = 0 columns (a.id as x)) g;
-- a pattern without a search keeps its predicate as written
select * from graph_table(net match (a)->(b) where ((a.id > 1 and a.id < 5) and (b.id > 1 and b.id < 9)) and (a.name <> 'x' and 2 > 1) columns (a.id as a, b.id as b)) order by a, b;

-- a search next to branches that end early, some before their reader of the
-- search has started: the search must still end (it did not, now and then).
-- The plan that shows it needs tables that were just loaded.
create table va (id bigint primary key, x int, s varchar(8));
create table vb (id bigint primary key, x int, t varchar(8));
create table eaa (id bigint primary key, w int, src bigint, dst bigint);
create table eab (id bigint primary key, w int, src bigint, dst bigint);
create table eba (id bigint primary key, w int, src bigint, dst bigint);
insert into va values (2,3,null),(1,2,'b'),(8,2,null),(7,2,'c'),(4,3,'c'),(6,2,null);
insert into vb values (8,1,'a'),(4,1,'c'),(1,3,'b');
insert into eaa values (1,0,2,8),(2,null,4,7),(3,2,1,8),(4,2,6,7),(5,1,8,4),(6,2,1,3),(7,1,5,7),(8,1,2,8),(9,0,6,8);
insert into eab values (1,0,7,4),(2,null,4,8),(3,null,2,4);
insert into eba values (1,1,8,1),(2,1,4,1),(3,null,4,6);
create property graph g vertex tables (va as va key (id) label A properties (id, x, s) label N properties (id, x), vb as vb key (id) label B properties (id, x, t) label N properties (id, x)) edge tables (eaa as eaa key (id) source key (src) references va (id) destination key (dst) references va (id) label E properties (id, w), eab as eab key (id) source key (src) references va (id) destination key (dst) references vb (id) label E properties (id, w), eba as eba key (id) source key (src) references vb (id) destination key (dst) references va (id) label E properties (id, w));
select count(*) from graph_table(g match p0 = (v0 is B)-[e00]-{,3}(v1 where v1.s <> 'a'), p1 = any shortest (v2 is N)<-[is E]-*(v3 is B where v3.t >= 'a') columns (v0.x as c0, v1.x as c1, v2.x as c3, v3.id as c4)) t;
select count(*) from graph_table(g match p0 = (v0 is B)-[e00]-{,3}(v1 where v1.s <> 'a'), p1 = any shortest (v2 is N)<-[is E]-*(v3 is B where v3.t >= 'a') columns (v0.x as c0, v1.x as c1, v2.x as c3, v3.id as c4)) t;
select count(*) from graph_table(g match p0 = (v0 is B)-[e00]-{,3}(v1 where v1.s <> 'a'), p1 = any shortest (v2 is N)<-[is E]-*(v3 is B where v3.t >= 'a') columns (v0.x as c0, v1.x as c1, v2.x as c3, v3.id as c4)) t;
select count(*) from graph_table(g match p0 = (v0 is B)-[e00]-{,3}(v1 where v1.s <> 'a'), p1 = any shortest (v2 is N)<-[is E]-*(v3 is B where v3.t >= 'a') columns (v0.x as c0, v1.x as c1, v2.x as c3, v3.id as c4)) t;
select count(*) from graph_table(g match p0 = (v0 is B)-[e00]-{,3}(v1 where v1.s <> 'a'), p1 = any shortest (v2 is N)<-[is E]-*(v3 is B where v3.t >= 'a') columns (v0.x as c0, v1.x as c1, v2.x as c3, v3.id as c4)) t;
select count(*) from graph_table(g match p0 = (v0 is B)-[e00]-{,3}(v1 where v1.s <> 'a'), p1 = any shortest (v2 is N)<-[is E]-*(v3 is B where v3.t >= 'a') columns (v0.x as c0, v1.x as c1, v2.x as c3, v3.id as c4)) t;
select count(*) from (select 1 from graph_table(g match p0 = (v0 is B)-[e00]-{,3}(v1 where v1.s <> 'a'), p1 = any shortest (v2 is N)<-[is E]-*(v3 is B where v3.t >= 'a') columns (v0.x as c0, v1.x as c1, v2.x as c3, v3.id as c4)) t limit 1) q;

-- a chain of 46 vertex tables: every edge table is inspected once for a
-- search, not once for every vertex table the search reaches
create table stop (id bigint primary key);
create table ride (id bigint primary key, src bigint, dst bigint);
insert into stop values (1), (2), (3);
insert into ride values (1, 1, 2), (2, 2, 3);
create property graph chain
vertex tables (
  stop as v0 key (id) label v0 properties (id), stop as v1 key (id) label v1 properties (id), stop as v2 key (id) label v2 properties (id),
  stop as v3 key (id) label v3 properties (id), stop as v4 key (id) label v4 properties (id), stop as v5 key (id) label v5 properties (id),
  stop as v6 key (id) label v6 properties (id), stop as v7 key (id) label v7 properties (id), stop as v8 key (id) label v8 properties (id),
  stop as v9 key (id) label v9 properties (id), stop as v10 key (id) label v10 properties (id), stop as v11 key (id) label v11 properties (id),
  stop as v12 key (id) label v12 properties (id), stop as v13 key (id) label v13 properties (id), stop as v14 key (id) label v14 properties (id),
  stop as v15 key (id) label v15 properties (id), stop as v16 key (id) label v16 properties (id), stop as v17 key (id) label v17 properties (id),
  stop as v18 key (id) label v18 properties (id), stop as v19 key (id) label v19 properties (id), stop as v20 key (id) label v20 properties (id),
  stop as v21 key (id) label v21 properties (id), stop as v22 key (id) label v22 properties (id), stop as v23 key (id) label v23 properties (id),
  stop as v24 key (id) label v24 properties (id), stop as v25 key (id) label v25 properties (id), stop as v26 key (id) label v26 properties (id),
  stop as v27 key (id) label v27 properties (id), stop as v28 key (id) label v28 properties (id), stop as v29 key (id) label v29 properties (id),
  stop as v30 key (id) label v30 properties (id), stop as v31 key (id) label v31 properties (id), stop as v32 key (id) label v32 properties (id),
  stop as v33 key (id) label v33 properties (id), stop as v34 key (id) label v34 properties (id), stop as v35 key (id) label v35 properties (id),
  stop as v36 key (id) label v36 properties (id), stop as v37 key (id) label v37 properties (id), stop as v38 key (id) label v38 properties (id),
  stop as v39 key (id) label v39 properties (id), stop as v40 key (id) label v40 properties (id), stop as v41 key (id) label v41 properties (id),
  stop as v42 key (id) label v42 properties (id), stop as v43 key (id) label v43 properties (id), stop as v44 key (id) label v44 properties (id),
  stop as v45 key (id) label v45 properties (id)
)
edge tables (
  ride as e0 key (id) source key (src) references v0 (id) destination key (dst) references v1 (id) label ride no properties,
  ride as e1 key (id) source key (src) references v1 (id) destination key (dst) references v2 (id) label ride no properties,
  ride as e2 key (id) source key (src) references v2 (id) destination key (dst) references v3 (id) label ride no properties,
  ride as e3 key (id) source key (src) references v3 (id) destination key (dst) references v4 (id) label ride no properties,
  ride as e4 key (id) source key (src) references v4 (id) destination key (dst) references v5 (id) label ride no properties,
  ride as e5 key (id) source key (src) references v5 (id) destination key (dst) references v6 (id) label ride no properties,
  ride as e6 key (id) source key (src) references v6 (id) destination key (dst) references v7 (id) label ride no properties,
  ride as e7 key (id) source key (src) references v7 (id) destination key (dst) references v8 (id) label ride no properties,
  ride as e8 key (id) source key (src) references v8 (id) destination key (dst) references v9 (id) label ride no properties,
  ride as e9 key (id) source key (src) references v9 (id) destination key (dst) references v10 (id) label ride no properties,
  ride as e10 key (id) source key (src) references v10 (id) destination key (dst) references v11 (id) label ride no properties,
  ride as e11 key (id) source key (src) references v11 (id) destination key (dst) references v12 (id) label ride no properties,
  ride as e12 key (id) source key (src) references v12 (id) destination key (dst) references v13 (id) label ride no properties,
  ride as e13 key (id) source key (src) references v13 (id) destination key (dst) references v14 (id) label ride no properties,
  ride as e14 key (id) source key (src) references v14 (id) destination key (dst) references v15 (id) label ride no properties,
  ride as e15 key (id) source key (src) references v15 (id) destination key (dst) references v16 (id) label ride no properties,
  ride as e16 key (id) source key (src) references v16 (id) destination key (dst) references v17 (id) label ride no properties,
  ride as e17 key (id) source key (src) references v17 (id) destination key (dst) references v18 (id) label ride no properties,
  ride as e18 key (id) source key (src) references v18 (id) destination key (dst) references v19 (id) label ride no properties,
  ride as e19 key (id) source key (src) references v19 (id) destination key (dst) references v20 (id) label ride no properties,
  ride as e20 key (id) source key (src) references v20 (id) destination key (dst) references v21 (id) label ride no properties,
  ride as e21 key (id) source key (src) references v21 (id) destination key (dst) references v22 (id) label ride no properties,
  ride as e22 key (id) source key (src) references v22 (id) destination key (dst) references v23 (id) label ride no properties,
  ride as e23 key (id) source key (src) references v23 (id) destination key (dst) references v24 (id) label ride no properties,
  ride as e24 key (id) source key (src) references v24 (id) destination key (dst) references v25 (id) label ride no properties,
  ride as e25 key (id) source key (src) references v25 (id) destination key (dst) references v26 (id) label ride no properties,
  ride as e26 key (id) source key (src) references v26 (id) destination key (dst) references v27 (id) label ride no properties,
  ride as e27 key (id) source key (src) references v27 (id) destination key (dst) references v28 (id) label ride no properties,
  ride as e28 key (id) source key (src) references v28 (id) destination key (dst) references v29 (id) label ride no properties,
  ride as e29 key (id) source key (src) references v29 (id) destination key (dst) references v30 (id) label ride no properties,
  ride as e30 key (id) source key (src) references v30 (id) destination key (dst) references v31 (id) label ride no properties,
  ride as e31 key (id) source key (src) references v31 (id) destination key (dst) references v32 (id) label ride no properties,
  ride as e32 key (id) source key (src) references v32 (id) destination key (dst) references v33 (id) label ride no properties,
  ride as e33 key (id) source key (src) references v33 (id) destination key (dst) references v34 (id) label ride no properties,
  ride as e34 key (id) source key (src) references v34 (id) destination key (dst) references v35 (id) label ride no properties,
  ride as e35 key (id) source key (src) references v35 (id) destination key (dst) references v36 (id) label ride no properties,
  ride as e36 key (id) source key (src) references v36 (id) destination key (dst) references v37 (id) label ride no properties,
  ride as e37 key (id) source key (src) references v37 (id) destination key (dst) references v38 (id) label ride no properties,
  ride as e38 key (id) source key (src) references v38 (id) destination key (dst) references v39 (id) label ride no properties,
  ride as e39 key (id) source key (src) references v39 (id) destination key (dst) references v40 (id) label ride no properties,
  ride as e40 key (id) source key (src) references v40 (id) destination key (dst) references v41 (id) label ride no properties,
  ride as e41 key (id) source key (src) references v41 (id) destination key (dst) references v42 (id) label ride no properties,
  ride as e42 key (id) source key (src) references v42 (id) destination key (dst) references v43 (id) label ride no properties,
  ride as e43 key (id) source key (src) references v43 (id) destination key (dst) references v44 (id) label ride no properties,
  ride as e44 key (id) source key (src) references v44 (id) destination key (dst) references v45 (id) label ride no properties
);
select * from graph_table(chain match p = any shortest (a is v0)-[is ride]-{1,1}(b) columns (a.id as a, b.id as b, path_length(p) as hops)) g order by a, b, hops;
select * from graph_table(chain match p = any shortest (a is v0)-[is ride]-{1,2}(b) columns (a.id as a, b.id as b, path_length(p) as hops)) g order by a, b, hops;
select count(*) as n, max(hops) as hops from graph_table(chain match p = any shortest (a is v0)-[is ride]-+(b) columns (b.id as b, path_length(p) as hops)) g;
-- a search from every vertex table is too large for one statement
select count(*) from graph_table(chain match any shortest (a)-[is ride]-+(b) columns (b.id as b)) g;

-- rejected by name
select * from graph_table(net match any shortest (a)->(b) columns (b.id as id));
select * from graph_table(net match any shortest (a)->*(b)->(c) columns (c.id as id));
select * from graph_table(net match any shortest (a)->{11,}(b) columns (b.id as id));
select * from graph_table(net match any shortest (a)->{11,20}(b) columns (b.id as id));
select * from graph_table(net match any longest (a)->*(b) columns (b.id as id));
select * from graph_table(net match (a)->*(b) columns (b.id as id));

drop database pgq_shortest;
