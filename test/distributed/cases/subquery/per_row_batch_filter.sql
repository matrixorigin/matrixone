drop database if exists per_row_batch_filter;
create database per_row_batch_filter;
use per_row_batch_filter;
create table node (id bigint primary key, shade int, small smallint unsigned);
create table link (id int primary key, src bigint, dst bigint);
insert into node values (1, 10, 1), (2, 20, null), (3, null, 3), (4, 40, 65535), (5, 50, 5);
insert into link values (1, 1, 2), (2, 2, 3), (3, null, 4), (4, 4, null), (5, 5, 6);

-- the outer query's own filters: constants, several of them, NULLs
select g.id, (select max(r.src) from link r where r.src <= g.id) m from (select id, shade from node where shade = 40) g order by g.id;
select g.id, (select max(r.src) from link r where r.src <= g.id) m from (select id, shade from node where shade > 10 and shade < 50) g order by g.id;
select g.id, (select max(r.src) from link r where r.src < g.id) m from (select id, shade from node where id <> 3) g where g.shade >= 10 order by g.id;
select count(*) from (select id, shade from node where shade = 41) g where (select max(r.src) from link r where r.src <= g.id) >= 1;

-- filters inside the subquery: a wider integer type, ranges, NULL captured values
select g.id, (select sum(r.dst) from link r where r.id <= g.id) s from (select * from node) g order by g.id;
select g.id, (select count(*) from link r where r.src >= g.small and r.src <= g.id) c from (select * from node) g order by g.id;
select g.id, (select count(*) from link r where r.src >= g.id and r.dst < g.shade) c from (select * from node) g order by g.id;
select g.id, (select count(*) from link r where r.src between g.id and g.id + 1) c from (select * from node) g order by g.id;

-- a filter that can fail keeps its order: the first condition drops the row it would fail on
create table edge_value (id int primary key, v bigint);
insert into edge_value values (1, 9223372036854775807), (2, 5);
select g.id, (select count(*) from link r where r.src <= g.v + 1) c from (select id, v from edge_value where v < 100) g order by g.id;
select g.id, (select count(*) from link r where r.src <= g.v + 1) c from (select id, v from edge_value) g order by g.id;

-- demand for one row
select g.id from (select id, shade from node where shade > 1) g where (select max(r.src) from link r where r.src <= g.id) >= 1 and g.id = 5 limit 1;
select count(*) from (select id from node where shade > 1) g where exists (select max(r.src) from link r where r.src > g.id having max(r.src) > 4);

-- more rows than one word of the selection holds
create table many (id int primary key, a bigint, b int, c smallint unsigned);
insert into many select result, if(result % 7 = 0, null, result), if(result % 5 = 0, null, 301 - result), result % 3 from generate_series(1, 300) g;
select count(*), count(m), sum(m) from (select g.id, (select max(r.src) from link r where r.src <= g.id) m from (select id from many where id <= 128) g) x;
select count(*), count(m), sum(m) from (select g.id, (select max(r.src) from link r where r.src <= g.id) m from (select id from many where id <= 129) g) x;
select count(*), count(m), sum(m) from (select g.id, (select max(r.src) from link r where r.src <= g.id) m from (select id from many where a >= 2 and b > 1) g) x;
select g.id, (select count(*) from many r where r.b <= g.id) c1, (select sum(r.id) from many r where r.a > g.id and r.b >= g.id and r.c <> g.id) c2 from (select * from node) g order by g.id;
select g.id, (select count(*) from many r where r.id between 128 and 129 and r.b >= g.id) c1, (select count(*) from many r where r.c = g.small) c2 from (select * from node) g order by g.id;

-- a row after the first 128 on which a filter fails, dropped by the condition before it or not
create table late_edge (id int primary key, v bigint);
insert into late_edge select result, if(result = 200, 9223372036854775807, result) from generate_series(1, 300) g;
select g.id, (select count(*) from late_edge r where r.id < 200 and r.v + 1 > g.id) c from (select * from node) g order by g.id;
select g.id, (select count(*) from late_edge r where r.id <= 200 and r.v + 1 > g.id) c from (select * from node) g order by g.id;
drop database per_row_batch_filter;
