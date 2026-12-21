-- A predicate or COLUMNS item with a subquery reads per-match slots that the
-- branches project. An ENUM slot behaves like the base table's column: its
-- label where it is shown, its stored ordinal in numeric uses, also inside a
-- subquery. The labels are digits that differ from the ordinals.
drop database if exists graph_enum_slots;
create database graph_enum_slots;
use graph_enum_slots;
-- ordinals: id 1 -> 1, ids 2, 3 and 21 -> 2; id 4 stores ordinal 0
create table colors (id bigint primary key, shade enum('2','1'), tags set('b','a'));
insert into colors values (1, '2', 'a'), (2, '1', 'b,a'), (3, '1', null);
insert ignore into colors values (4, 'none', 'b');
create table more (id bigint primary key, shade enum('2','1'), tags set('b','a'));
insert into more values (21, '1', 'b');
create table hues (id bigint primary key, src bigint, dst bigint);
insert into hues values (1, 1, 2), (2, 2, 1), (3, 2, 3), (4, 3, 4);
create table tints (id bigint primary key, src bigint, dst bigint);
insert into tints values (1, 1, 21);
create property graph bright
    vertex tables (colors as colors key (id) label node properties (id, shade, tags))
    edge tables (hues as hues key (id) source key (src) references colors (id) destination key (dst) references colors (id) label link no properties);
create property graph wide
    vertex tables (
        colors as colors key (id) label node properties (id, shade, tags),
        more as more key (id) label node properties (id, shade, tags))
    edge tables (
        hues as hues key (id) source key (src) references colors (id) destination key (dst) references colors (id) label link no properties,
        tints as tints key (id) source key (src) references colors (id) destination key (dst) references more (id) label link no properties);

-- element predicates with a subquery
select * from graph_table(bright match (a where exists (select 1 where cast(a.shade as unsigned) = 1))-[is link]->{1,1}(b) columns (a.id as a, b.id as b)) order by a, b;
select * from graph_table(bright match (a where cast(a.shade as unsigned) = 1 and exists (select 1))-[is link]->{1,1}(b) columns (a.id as a, b.id as b)) order by a, b;
select * from graph_table(bright match (a where exists (select 1 where a.shade = 2))-[is link]->{1,1}(b) columns (a.id as a, b.id as b)) order by a, b;
select * from graph_table(bright match (a where exists (select 1 where a.shade in (2) and a.shade + 0 > 1))-[is link]->{1,1}(b) columns (a.id as a, b.id as b)) order by a, b;

-- COLUMNS with subqueries: ordinals in numeric uses, labels where shown
select * from graph_table(bright match (a)-[is link]->{1,1}(b) columns (a.id as a, b.id as b, (select cast(a.shade as unsigned)) as o, (select a.shade + 0) as p, (select a.shade) as l, a.shade as s, cast(a.shade as unsigned) as d)) order by a, b;
select * from graph_table(bright match (a)-[is link]->{1,1}(b) columns (a.id as a, (select cast(a.shade as unsigned)) + (select cast(b.shade as unsigned)) as s, b.shade as l, matchnum() > 0 as m)) order by a, s, l;
select * from graph_table(bright match (a)-[is link]->{1,1}(b) columns (b.id as b, b.shade as s, (select b.shade + 0) as n, (select concat(b.shade, '!')) as c)) order by b;

-- ANY SHORTEST
select * from graph_table(bright match p = any shortest (a where exists (select 1 where cast(a.shade as unsigned) = 1))-[is link]->+(b) columns (a.id as a, b.id as b, (select cast(b.shade as unsigned)) as o, b.shade as l, path_length(p) as n)) order by a, b;
select * from graph_table(bright match any shortest (a)-[is link]->+(b where exists (select 1 where b.shade + 0 = 1)) columns (a.id as a, b.id as b, (select b.shade + 0) as o)) order by a, b;

-- slots of two vertex tables cross a UNION ALL
select * from graph_table(wide match (a)-[is link]->(b where exists (select 1 where cast(b.shade as unsigned) = 2)) columns (a.id as a, b.id as b, b.shade as l, (select b.shade + 0) as o)) order by a, b;
select l, count(*) from graph_table(wide match (a)-[is link]->(b) columns (b.shade as l, (select 1) as o)) g group by l order by l;
select * from graph_table(wide match (a)-[is link]->(b) columns (max(b.shade) as mx, min(b.shade) as mn, count(distinct b.shade) as cd));

-- SET slots keep their labels
select * from graph_table(wide match (a)-[is link]->(b) columns (b.id as b, (select b.tags) as t, b.tags as u, (select 1) as o)) order by b;

-- a property keeps one declared type: an altered table makes the graph invalid
alter table more modify shade enum('1','2');
select * from graph_table(wide match (a)-[is link]->(b) columns (b.shade as l, (select 1) as o));

drop property graph wide;
drop property graph bright;
drop database graph_enum_slots;
