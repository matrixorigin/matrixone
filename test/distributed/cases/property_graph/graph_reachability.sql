-- Reachability over a property graph, written as a recursive CTE: the first
-- branch finds the first hop with GRAPH_TABLE, and the second branch joins the
-- rows found in the last round with GRAPH_TABLE again to go one hop further.
-- UNION drops the rows found before, so the recursion ends on cycles,
-- self-loops and parallel edges. The number of rounds is limited by
-- cte_max_recursion_depth, the retained rows by cte_max_memory_bytes.
set @old_cte_max_recursion_depth = @@session.cte_max_recursion_depth;
drop database if exists pgq_reach;
create database pgq_reach;
use pgq_reach;
-- 1 -> 2 -> 3 -> 1 is a cycle, and 3 -> 4 leaves it; 4 has a self-loop;
-- 5 -> 6 is a second component with two parallel edges; 7 has no edge.
create table node (id bigint primary key, name varchar(16));
create table link (id bigint primary key, src bigint, dst bigint);
insert into node values (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (5, 'e'), (6, 'f'), (7, 'g');
insert into link values (1, 1, 2), (2, 2, 3), (3, 3, 1), (4, 3, 4), (5, 4, 4), (6, 5, 6), (7, 5, 6);
create property graph net
    vertex tables (node as node key (id) label node properties (id, name))
    edge tables (link as link key (id)
        source key (src) references node (id)
        destination key (dst) references node (id)
        label link no properties);

-- Transitive closure: the pairs connected by one or more edges. A vertex
-- reaches itself only on a cycle or a self-loop.
with recursive reach (src, dst) as (
    select src, dst from graph_table(net match (a is node)-[is link]->(b is node) columns (a.id as src, b.id as dst)) g
    union
    select r.src, g.dst from reach r
        join graph_table(net match (a is node)-[is link]->(b is node) columns (a.id as src, b.id as dst)) g on g.src = r.dst
) select src, dst from reach order by src, dst;

-- The vertices reachable from one vertex: filter it in the first branch, so
-- that only its rows are followed.
with recursive reach (id) as (
    select id from graph_table(net match (a is node where a.name = 'b')-[is link]->(b is node) columns (b.id as id)) g
    union
    select g.dst from reach r
        join graph_table(net match (a is node)-[is link]->(b is node) columns (a.id as src, b.id as dst)) g on g.src = r.id
) select n.name from reach r join node n on n.id = r.id order by n.name;

-- The vertices that reach one vertex: the same with the edges reversed. d is
-- reachable from b but does not reach it.
with recursive reach (id) as (
    select id from graph_table(net match (a is node where a.name = 'b')<-[is link]-(b is node) columns (b.id as id)) g
    union
    select g.dst from reach r
        join graph_table(net match (a is node)<-[is link]-(b is node) columns (a.id as src, b.id as dst)) g on g.src = r.id
) select n.name from reach r join node n on n.id = r.id order by n.name;

-- Connected components, named by their smallest vertex: start with every vertex
-- reaching itself and follow edges in either direction. The pairs grow with the
-- square of the component size.
with recursive reach (src, dst) as (
    select id, id from graph_table(net match (a is node) columns (a.id as id)) g
    union
    select r.src, g.dst from reach r
        join graph_table(net match (a is node)-[is link]-(b is node) columns (a.id as src, b.id as dst)) g on g.src = r.dst
) select src as id, min(dst) as component from reach group by src order by id;

-- Hop distances: the hop count makes the rows of every round new, so UNION alone
-- does not end on a cycle and the count needs a bound. A shortest path has at
-- most as many edges as the graph has vertices, here 7. The longest walk found
-- shows that the bound is what stops the pairs on or behind a cycle.
with recursive reach (src, dst, hops) as (
    select src, dst, 1 from graph_table(net match (a is node)-[is link]->(b is node) columns (a.id as src, b.id as dst)) g
    union
    select r.src, g.dst, r.hops + 1 from reach r
        join graph_table(net match (a is node)-[is link]->(b is node) columns (a.id as src, b.id as dst)) g on g.src = r.dst
        where r.hops < 7
) select src, dst, min(hops) as distance, max(hops) as longest_walk from reach group by src, dst order by src, dst;

-- UNION ALL keeps every walk, so it fails at the recursion limit on a cycle.
-- UNION ends under the same limit.
set session cte_max_recursion_depth = 5;
with recursive reach (src, dst) as (
    select src, dst from graph_table(net match (a is node where a.name = 'd')-[is link]->(b is node) columns (a.id as src, b.id as dst)) g
    union all
    select r.src, g.dst from reach r
        join graph_table(net match (a is node)-[is link]->(b is node) columns (a.id as src, b.id as dst)) g on g.src = r.dst
) select count(*) from reach;
with recursive reach (src, dst) as (
    select src, dst from graph_table(net match (a is node where a.name = 'd')-[is link]->(b is node) columns (a.id as src, b.id as dst)) g
    union
    select r.src, g.dst from reach r
        join graph_table(net match (a is node)-[is link]->(b is node) columns (a.id as src, b.id as dst)) g on g.src = r.dst
) select count(*) from reach;

set session cte_max_recursion_depth = @old_cte_max_recursion_depth;
drop database pgq_reach;
