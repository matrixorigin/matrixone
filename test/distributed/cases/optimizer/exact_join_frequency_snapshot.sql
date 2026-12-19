-- The two scans have identical schema and row counts. The historical left
-- table has keys 1..100, while its current statistics describe only key 1000.
drop snapshot if exists exact_join_frequency_snap;
drop database if exists exact_join_frequency_snapshot;
create database exact_join_frequency_snapshot;
use exact_join_frequency_snapshot;
create table hist(id int primary key, k int not null);
create table dim(id int primary key, k int not null);
insert into hist select g.result, g.result from generate_series(1,100) g;
insert into dim select g.result, 1000 from generate_series(1,100) g;
-- @ignore:7,8,10
analyze table hist(k) fullscan;
-- @ignore:7,8,10
analyze table dim(k) fullscan;
create snapshot exact_join_frequency_snap for database exact_join_frequency_snapshot;
update hist set k=1000;
-- @ignore:7,8,10
analyze table hist(k) fullscan;

-- Both current scans may use the exact frequency summary.
select count(*) as joined from hist h join dim d on h.k=d.k;
-- @regex("Join[^}]*estimated_rows[^0-9]*10000[},]", true)
explain format=json select h.id from hist h join dim d on h.k=d.k;

-- A historical scan must use its own snapshot's statistics, even though the
-- table ID, schema version, and row count still match the current cache.
select count(*) as joined from hist{snapshot='exact_join_frequency_snap'} h join dim d on h.k=d.k;
-- @regex("Join[^}]*estimated_rows[^0-9]*100[},]", true)
explain format=json select h.id from hist{snapshot='exact_join_frequency_snap'} h join dim d on h.k=d.k;

drop snapshot exact_join_frequency_snap;
drop database exact_join_frequency_snapshot;
