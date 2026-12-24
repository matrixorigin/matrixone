drop database if exists join_count_pushdown;
create database join_count_pushdown;
use join_count_pushdown;
create table edge(id int not null primary key, src bigint, dst bigint);
create table attr(id int not null primary key, k bigint, v int);
create table closed(src bigint not null, dst bigint not null);
create table few(k bigint not null primary key);
insert into edge select result, result%50, case when result%10=0 then null else result%60 end from generate_series(1,20000) g;
insert into attr select result, case when result%9=0 then null else result%60 end, result%3 from generate_series(1,20000) g;
insert into closed select result%50, result%60 from generate_series(1,200) g;
insert into few values (1),(2);
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'join_count_pushdown.edge');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'join_count_pushdown.attr');
-- @regex("returnStr.*OK",true)
select mo_ctl('dn', 'flush', 'join_count_pushdown.closed');
-- @ignore:7,8,10
analyze table edge(src, dst);
-- @ignore:7,8,10
analyze table attr(k, v);
-- @ignore:7,8,10
analyze table closed(src, dst);
-- one join; NULL keys match nothing
-- @regex("sum[(]count[(][*][)][)]", true)
explain select count(*) from edge join attr on attr.k = edge.dst;
select count(*) from edge join attr on attr.k = edge.dst;
select count(*) from (select edge.id, attr.id from edge join attr on attr.k = edge.dst limit 100000000) t(a, b);
-- an inequality between the other inputs, and an anti join above
-- @regex("sum[(]count[(][*][)][)]", true)
explain select count(*) from edge e1 join closed e2 on e1.dst = e2.src and e1.src <> e2.dst join attr on attr.k = e2.dst;
select count(*) from edge e1 join closed e2 on e1.dst = e2.src and e1.src <> e2.dst join attr on attr.k = e2.dst;
-- @regex("sum[(]count[(][*][)][)]", true)
explain select count(*) from edge join attr on attr.k = edge.dst where not exists (select 1 from closed c where c.src = edge.src and c.dst = attr.k);
select count(*) from edge join attr on attr.k = edge.dst where not exists (select 1 from closed c where c.src = edge.src and c.dst = attr.k);
-- no joined row: the count is 0, not NULL
select count(*) from edge join attr on attr.k = edge.dst where attr.v = 7;
select count(*), count(*) + 1 from edge join attr on attr.k = edge.dst where edge.id < 0;
-- the count keeps its type
create table counted as select count(*) as n from edge join attr on attr.k = edge.dst;
desc counted;
select n from counted;
select k from few where k < (select count(*) from edge join attr on attr.k = edge.dst) order by k;
-- not rewritten: a small third input, a volatile condition, a filter that can fail, other aggregates
-- @regex("sum[(]count[(][*][)][)]", false)
explain select count(*) from edge join attr on attr.k = edge.id join few on few.k = attr.k;
select count(*) from edge join attr on attr.k = edge.id join few on few.k = attr.k;
-- @regex("sum[(]count[(][*][)][)]", false)
explain select count(*) from edge join attr on attr.k = edge.dst and rand() < 2;
select count(*) from edge join attr on attr.k = edge.dst and rand() < 2;
-- @regex("sum[(]count[(][*][)][)]", false)
explain select count(*) from edge join attr on attr.k = edge.dst where 10 / edge.id > 0;
select count(*) from edge join attr on attr.k = edge.dst where 10 / edge.id > 0;
select count(*), max(attr.v) from edge join attr on attr.k = edge.dst;
select attr.v, count(*) from edge join attr on attr.k = edge.dst group by attr.v order by attr.v;
drop database join_count_pushdown;
