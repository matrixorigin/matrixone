drop snapshot if exists cross_join_demand_snap;
drop database if exists cross_join_demand;
create database cross_join_demand;
use cross_join_demand;
set @saved_cross_join_dop = @@max_dop;
set max_dop = 1;
create table r (id bigint primary key, v bigint not null);
create table t (id bigint primary key, v bigint not null);
create table d (id bigint primary key, v bigint not null);
create table e (id bigint primary key);
insert into d values (0,0), (1,10), (2,20);
-- The unordered result has a stable cardinality. Both inputs and the build payload are bounded.
insert into r select g.result,g.result from generate_series(1,8192) g;
insert into t select g.result,g.result from generate_series(1,8192) g;
select count(*) as n from (select r.id as a, t.id as b from r cross join t limit 8) x;
-- @regex("(?i)product .*InRows:8 OutRows:64 ", true)
-- @regex("(?i)hash build .*InRows:8 OutRows:0 ", true)
explain phyplan analyze select count(*) as n from (select r.id as a, t.id as b from r cross join t limit 8) x;
select count(*) as n, sum(id) as ids, sum(v) as vals, sum(bv) as side from (select r.id, r.v, b.v as bv from r cross join (select id,v from d where id=0) b order by r.id limit 64) x;
-- @regex("(?i)product .*InRows:64 OutRows:64 ", true)
explain phyplan analyze select count(*) as n, sum(id) as ids, sum(v) as vals, sum(bv) as side from (select r.id, r.v, b.v as bv from r cross join (select id,v from d where id=0) b order by r.id limit 64) x;
insert into r select g.result,g.result from generate_series(8193,16384) g;
insert into t select g.result,g.result from generate_series(8193,16384) g;
select count(*) as n from (select r.id as a, t.id as b from r cross join t limit 8) x;
-- @regex("(?i)product .*InRows:8 OutRows:64 ", true)
-- @regex("(?i)hash build .*InRows:8 OutRows:0 ", true)
explain phyplan analyze select count(*) as n from (select r.id as a, t.id as b from r cross join t limit 8) x;
select count(*) as n, sum(id) as ids, sum(v) as vals, sum(bv) as side from (select r.id, r.v, b.v as bv from r cross join (select id,v from d where id=0) b order by r.id limit 64) x;
-- @regex("(?i)product .*InRows:64 OutRows:64 ", true)
explain phyplan analyze select count(*) as n, sum(id) as ids, sum(v) as vals, sum(bv) as side from (select r.id, r.v, b.v as bv from r cross join (select id,v from d where id=0) b order by r.id limit 64) x;
-- Empty and small inputs still obey the final cap, including LIMIT 0.
select count(*) as n from (select r.id from r cross join e limit 8) x;
select count(*) as n from (select e.id from e cross join r limit 8) x;
select count(*) as n from (select r.id from r cross join t limit 0) x;
select count(*) as n from (select d.id from d a cross join d on a.id < d.id limit 8) x;
select count(*) as n from (select e.id from e cross join d limit 8) x;
insert into e values (1),(2);
select count(*) as n from (select e.id from e cross join d limit 8) x;
select count(*) as n from (select r.id from r cross join (select id from d order by id limit 2 offset 1) b limit 8) x;
select count(*) as n from (select r.id from r cross join t limit 8 offset 2) x;
-- Only an exact singleton proof and unique ordering admit the ordered rewrite.
select r.id, b.v from r cross join (select v from d where id=1) b order by r.id desc limit 2 offset 3;
select r.id, b.v from (select v from d where id=1) b cross join r order by r.id limit 2;
select r.id, b.v from r cross join (select v from d where id=3) b order by r.id limit 2;
select r.id, d.id as b from r cross join d order by r.id, d.id limit 2 offset 1;
-- Keep full inputs for fallible or volatile work and for unproven sort keys.
-- @regex("(?i)hash build .*InRows:[0-9]{3,} ", true)
explain phyplan analyze select count(*) as n from (select r.id from r cross join t where abs(r.v) > 0 limit 8) x;
-- @regex("(?i)hash build .*InRows:[0-9]{3,} ", true)
explain phyplan analyze select rand() as a from r cross join t limit 8;
-- @regex("(?i)product .*OutRows:[0-9]{3,} ", true)
explain phyplan analyze select r.id, b.v from r cross join (select v from d where id=0) b order by r.v limit 8;
-- @regex("(?i)product .*OutRows:5 ", true)
explain phyplan analyze select r.id, b.v from r cross join (select v from d where id=1) b order by r.id desc limit 2 offset 3;

-- Prepared executions retain final pagination and reset the bounded scans.
prepare cd from 'select count(*) as n from (select r.id from r cross join t limit ?) x';
set @cd_limit=3;
execute cd using @cd_limit;
set @cd_limit=0;
execute cd using @cd_limit;
deallocate prepare cd;
select sql_calc_found_rows 1 as one from e cross join d limit 1;
select found_rows() as n;
prepare cd_static from 'select count(*) as n from (select r.id from r cross join t limit 8) x';
execute cd_static;
execute cd_static;
deallocate prepare cd_static;
-- Both optimizations preserve the historical scan, even when only one input uses a snapshot.
create snapshot cross_join_demand_snap for database cross_join_demand;
insert into r values (16385,16385);
select count(*) as n from (select r.id from r{snapshot='cross_join_demand_snap'} cross join t limit 8) x;
-- @regex("(?i)hash build .*InRows:[0-9]{3,} ", true)
explain phyplan analyze select count(*) as n from (select r.id from r{snapshot='cross_join_demand_snap'} cross join t limit 8) x;
select r.id, b.v from r{snapshot='cross_join_demand_snap'} cross join (select v from d where id=1) b order by r.id desc limit 2;
-- @regex("(?i)product .*OutRows:[0-9]{3,} ", true)
explain phyplan analyze select r.id, b.v from r{snapshot='cross_join_demand_snap'} cross join (select v from d where id=1) b order by r.id desc limit 2;
drop snapshot cross_join_demand_snap;
-- Legacy multi-target DELETE plans its derived SELECTs before attaching the write steps.
create table u (id bigint primary key);
create table v (id bigint primary key);
insert into u values (1),(2),(8),(9);
insert into v values (1),(2),(8),(9);
-- @regex("(?i)hash build .*InRows:[0-9]{3,} ", true)
explain phyplan analyze delete u,v from u join v on u.id=v.id join (select count(*) as n from (select r.id from r cross join t limit 8) x) s on u.id=s.n;
delete u,v from u join v on u.id=v.id join (select count(*) as n from (select r.id from r cross join t limit 8) x) s on u.id=s.n;
-- @regex("(?i)product .*OutRows:[0-9]{3,} ", true)
explain phyplan analyze delete u,v from u join v on u.id=v.id join (select r.id from r cross join (select v from d where id=1) b order by r.id limit 2) s on u.id=s.id;
delete u,v from u join v on u.id=v.id join (select r.id from r cross join (select v from d where id=1) b order by r.id limit 2) s on u.id=s.id;
select id from u order by id;
select id from v order by id;
set max_dop = @saved_cross_join_dop;
drop database cross_join_demand;
select count(*) as remaining_snapshots from mo_catalog.mo_snapshots where sname = 'cross_join_demand_snap';
select count(*) as remaining_databases from mo_catalog.mo_database where datname = 'cross_join_demand';
