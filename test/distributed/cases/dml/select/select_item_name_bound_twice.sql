-- HAVING and ORDER BY can name a select item that reads a column of the same
-- name from an outer query. A query block that is planned more than once must
-- resolve that name the same way each time.
drop database if exists select_item_name_bound_twice;
create database select_item_name_bound_twice;
use select_item_name_bound_twice;
create table w(id bigint primary key, k bigint);
insert into w values (1, 5), (2, 1), (3, null);

-- grouping sets
select a.id, (select count(*) from (select +id group by id with rollup having id = 1) q) as n from w a order by a.id;
select a.id, (select count(*) from (select +id group by id with rollup having id is null) q) as n from w a order by a.id;
select a.id, (select count(*) from (select +(+id) group by id with rollup having id = 1 or id is null) q) as n from w a order by a.id;
select a.id, (select count(*) from (select +id, +k group by id, k with rollup having id = 2 and k is null) q) as n from w a order by a.id;
select a.id, (select count(*) from (select +id group by cube(id) having id = 1) q) as n from w a order by a.id;
select a.id, (select count(*) from (select +id group by grouping sets ((id), ()) having id = 1) q) as n from w a order by a.id;

-- a CTE that is read twice
select a.id, (with c as (select +id group by id having id = 2) select count(*) from c c1, c c2) as n from w a order by a.id;
select a.id, (with c as (select -id as id order by id + 1 limit 1) select count(*) from c c1, c c2) as n from w a order by a.id;

-- the same when the block has repeated aliases
select a.id, (with c as (select -id as id, 1 as z, 2 as z order by id + 1 limit 1) select count(*) from c c1, c c2) as n from w a order by a.id;
select a.id, (with c as (select id as id, -id as id from w b where b.id > a.id order by id + 1 limit 1) select count(*) from c c1, c c2) as n from w a order by a.id;
prepare p from 'select a.id, (select q.m from (select -k as k, b.id as m, 1 as z, 2 as z from (select id from w) b order by k * b.id, m limit 1) q) as n from w a order by a.id';
execute p;
execute p;
deallocate prepare p;

-- a prepared statement that runs twice
prepare p from 'select a.id, (select count(*) from (select +id group by id having id = 2) q) as n from w a order by a.id';
execute p;
execute p;
deallocate prepare p;

-- local columns keep their result
select +k, count(*) as n from w group by k with rollup having k > 1 or k is null order by k, n;
select -k as x, count(*) as n from w group by k with rollup having x < -1 order by x;

-- a stored view keeps sorting by its select item when the table gets a column
-- with the name of that item
create view v as select *, -id as x from w order by x + 1 limit 1;
select * from v;
alter table w add column x bigint default 0;
update w set x = id;
select * from v;

-- a prepared statement still runs after a column with the name of its select
-- item has come and gone
prepare p from 'select id, -id as y from w order by y + 1 limit 1';
execute p;
alter table w add column y bigint default 0;
alter table w drop column y;
execute p;
execute p;
deallocate prepare p;

drop database select_item_name_bound_twice;
