drop database if exists mv_retractions;
create database mv_retractions;
use mv_retractions;
create table src(id int primary key, k int, x double, u bigint unsigned);
insert into src values (1,1,1e16,10000000000000000000),(2,1,1,20),(3,1,null,null);
-- Keep the exact and approximate aggregates in separate views. Otherwise a
-- boundary rebuild of the floating sum would mask errors in exact subtraction.
create materialized view exact_mv refresh fast on change as
select k, sum(u) s, avg(u) a, sum(distinct u) ds, avg(distinct u) da from src group by k;
create materialized view approx_mv refresh fast on change as
select k, sum(x) s, avg(x) a, count(distinct u) n from src group by k;
create materialized view labels as select distinct k, 42 tag from src;
-- @wait_expect(2, 30)
select count(*)=1 and min(s)=10000000000000000020 as exact_initial from exact_mv;
-- @wait_expect(2, 30)
select count(*)=1 and min(n)=2 and min(s)>=1e16 as approx_initial from approx_mv;
-- @wait_expect(2, 30)
select count(*)=1 and min(tag)=42 as labels_initial from labels;
create index totals on exact_mv(s);
-- Batched cancellation must use the whole group even without a delete.
insert into src values (6,1,-1e16,null),(7,1,1,null);
-- @wait_expect(2, 30)
select count(*)=1 and min(m.s)=min(d.s) and min(m.a)=min(d.a) as batch_cancellation from approx_mv m join (select k,sum(x) s,avg(x) a from src group by k) d on m.k=d.k;
delete from src where id in (1,6,7);
-- @wait_expect(2, 30)
select count(*)=1 and min(s)=20 and min(a)=20 and min(ds)=20 and min(da)=20 as exact_after_delete from exact_mv;
-- @wait_expect(2, 30)
select count(*)=1 and min(n)=1 and min(s)=1 and min(a)=1 as approx_after_delete from approx_mv;
insert into src values (4,1,2,20),(5,2,5,5);
-- @wait_expect(2, 30)
select count(*)=2 and max(s)=40 and max(ds)=20 as exact_after_insert from exact_mv;
-- @wait_expect(2, 30)
select count(*)=1 and min(n)=1 and min(s)=3 and min(a)=1.5 as approx_after_insert from approx_mv where k=1;
-- @wait_expect(2, 30)
select count(*)=2 and min(tag)=42 and max(k)=2 as labels_after_insert from labels;
delete from src where id in (2,4,5);
-- @wait_expect(2, 30)
select count(*)=1 and count(s)=0 and count(a)=0 and count(ds)=0 and count(da)=0 as exact_null_only from exact_mv;
-- @wait_expect(2, 30)
select count(*)=1 and count(s)=0 and count(a)=0 and max(n)=0 as approx_null_only from approx_mv;
drop materialized view labels;
drop materialized view exact_mv;
drop materialized view approx_mv;
select count(*)=1 and min(relname)='src' as no_hidden_relations from mo_catalog.mo_tables where reldatabase='mv_retractions';
select count(*)=0 as no_orphan_indexes from mo_catalog.mo_indexes i
left join mo_catalog.mo_tables t on i.table_id=t.rel_id
where t.rel_id is null and i.database_id=(select reldatabase_id from mo_catalog.mo_tables where reldatabase='mv_retractions' and relname='src');
drop database mv_retractions;
