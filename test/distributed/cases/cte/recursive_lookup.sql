-- The steps of a recursive CTE look up their keys in a table of 100,000 rows or more.
drop database if exists recursive_lookup;
create database recursive_lookup;
use recursive_lookup;
create table reply(id bigint primary key, up bigint, kind varchar(10));
create table edge(src bigint, dst bigint, w int, primary key(src, dst));
create table child(parent bigint, id bigint) cluster by parent;
create table name(id varchar(20) primary key, up varchar(20));
create table vertex(id bigint primary key, kind int);
insert into reply select result, if(result % 1000 = 0, null, result - 1), concat('k', result % 3) from generate_series(1, 120000) g;
insert into edge select result, result * 7 % 120000, result % 5 from generate_series(1, 120000) g;
insert into edge select result, result * 11 % 120000 + 120000, 9 from generate_series(1, 120000) g;
insert into child select if(result % 10 = 0, null, result % 50000), result from generate_series(1, 120000) g;
insert into name select concat('n', result), concat('n', result div 3) from generate_series(1, 120000) g;
insert into vertex select result, result % 3 from generate_series(1, 50000) g;
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'recursive_lookup.reply');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'recursive_lookup.edge');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'recursive_lookup.child');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'recursive_lookup.name');
-- @ignore:7,8,10
analyze table reply(id, up, kind);
-- @ignore:7,8,10
analyze table edge(src, dst, w);
-- @ignore:7,8,10
analyze table child(parent, id);
-- @ignore:7,8,10
analyze table name(id, up);
-- primary key, leading column of a composite key, cluster key
-- @regex("lookup join", true)
explain phyplan with recursive r(id, d) as (select 5005, 0 union all select t.up, r.d + 1 from r join reply t on t.id = r.id) select * from r;
with recursive r(id, d) as (select 5005, 0 union all select t.up, r.d + 1 from r join reply t on t.id = r.id) select * from r order by d;
-- @regex("lookup join", true)
explain phyplan with recursive r(v, d) as (select 5, 0 union all select e.dst, r.d + 1 from r join edge e on e.src = r.v where r.d < 4) select * from r;
with recursive r(v, d) as (select 5, 0 union all select e.dst, r.d + 1 from r join edge e on e.src = r.v where r.d < 4) select * from r order by d, v;
-- @regex("lookup join", true)
explain phyplan with recursive r(v, d) as (select 7, 0 union all select c.id, r.d + 1 from r join child c on c.parent = r.v where r.d < 2) select * from r;
with recursive r(v, d) as (select 7, 0 union all select c.id, r.d + 1 from r join child c on c.parent = r.v where r.d < 2) select * from r order by d, v;
-- string keys that meet again
with recursive r(id, up, d) as (select id, up, 0 from name where id in ('n99999', 'n99998', 'n4') union all select t.id, t.up, r.d + 1 from r join name t on t.id = r.up where r.d < 3) select * from r order by d, id;
-- NULL keys match nothing
with recursive r(v, d) as (select up, 0 from reply where id in (1000, 2000, 2) union all select t.up, r.d + 1 from r join reply t on t.id = r.v) select * from r order by d, v;
-- filter on the table, second condition, residual condition
with recursive r(v, d) as (select 5, 0 union all select e.dst, r.d + 1 from r join edge e on e.src = r.v and e.w < 9 where r.d < 6) select * from r order by d, v;
with recursive r(v, d) as (select 35, 0 union all select e.dst, r.d + 1 from r join edge e on e.src = r.v and e.dst > r.v where r.d < 6) select * from r order by d, v;
-- UNION DISTINCT over a cycle, two lookups in one member, two recursive members
with recursive r(v) as (select 5 union select e.dst from r join edge e on e.src = r.v and e.w < 9) select count(*), sum(v) from r;
-- @regex("lookup join", true)
explain phyplan with recursive r(v, d) as (select 5, 0 union all select t.up, r.d + 1 from r, edge e, reply t where e.src = r.v and t.id = e.dst and r.d < 4) select * from r;
with recursive r(v, d) as (select 5, 0 union all select t.up, r.d + 1 from r, edge e, reply t where e.src = r.v and t.id = e.dst and r.d < 4) select * from r order by d, v;
-- a recursion that starts from a whole table joins the tables before it
with recursive r(v, d) as (select id, 0 from reply union all select t.up, r.d + 1 from r, edge e, reply t where e.src = r.v and t.id = e.dst and r.d < 2) select d, count(*), sum(v) from r group by d order by d;
-- a small table on both ends of the lookup
-- @regex("lookup join", true)
explain phyplan with recursive r(v, d) as (select cast(5 as signed), 0 union all select b.id, r.d + 1 from r, vertex a, edge e, vertex b where a.id = r.v and a.kind > 0 and e.src = a.id and b.id = e.dst and r.d < 6) select * from r;
with recursive r(v, d) as (select cast(5 as signed), 0 union all select b.id, r.d + 1 from r, vertex a, edge e, vertex b where a.id = r.v and a.kind > 0 and e.src = a.id and b.id = e.dst and r.d < 6) select * from r order by d, v;
with recursive r(v, d) as (select 7, 0 union all select e.dst, r.d + 1 from r join edge e on e.src = r.v where r.d < 2 union all select c.id, r.d + 1 from r join child c on c.parent = r.v where r.d < 2) select * from r order by d, v;
-- a first step with many keys, and more steps than lookups pay off for
with recursive r(v, d) as (select id, 0 from reply union all select t.up, r.d + 1 from r join reply t on t.id = r.v where r.d < 3) select d, count(*), sum(v) from r group by d order by d;
with recursive r(v, d) as (select 5999, 0 union all select t.up, r.d + 1 from r join reply t on t.id = r.v) select count(*), min(v), max(d) from r;
-- the statement sees its transaction's rows
begin;
insert into reply values (900002, 900001, 'x'), (900001, 5003, 'x');
delete from reply where id = 5001;
update reply set up = 900003 where id = 5002;
with recursive r(id, d) as (select 900002, 0 union all select t.up, r.d + 1 from r join reply t on t.id = r.id) select * from r order by d;
rollback;
with recursive r(id, d) as (select 900002, 0 union all select t.up, r.d + 1 from r join reply t on t.id = r.id) select * from r order by d;
-- committed rows that are not flushed
insert into reply values (900002, 900001, 'x'), (900001, 5003, 'x');
delete from reply where id = 5001;
with recursive r(id, d) as (select 900002, 0 union all select t.up, r.d + 1 from r join reply t on t.id = r.id) select * from r order by d;
prepare s from 'with recursive r(v, d) as (select cast(? as signed), 0 union all select e.dst, r.d + 1 from r join edge e on e.src = r.v and e.w < ? where r.d < 3) select * from r order by d, v';
set @v = 5, @w = 9;
execute s using @v, @w;
set @v = 35, @w = 10;
execute s using @v, @w;
deallocate prepare s;
drop database recursive_lookup;
