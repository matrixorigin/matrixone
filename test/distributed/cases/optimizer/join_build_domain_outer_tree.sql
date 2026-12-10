-- Join-build domains are planned in a tree that holds an outer RIGHT join, as
-- in TPC-H Q20. The RIGHT join here preserves every 'forest' partsupp row,
-- with or without lineitems, and both of its inputs are SEMI joins whose probe
-- scans (lineitem, partsupp) take the 'forest' part keys as a domain. A domain
-- may reject only rows its own SEMI join would drop, so the preserved rows,
-- matched and unmatched, must equal those of the same query with runtime
-- filters disabled.
drop database if exists join_domain_outer_tree_bvt;
create database join_domain_outer_tree_bvt;
use join_domain_outer_tree_bvt;
set @join_domain_outer_tree_saved_hints=@@session.optimizer_hints;
create table part (p_partkey int primary key, p_name varchar(30));
create table partsupp (ps_partkey int, ps_suppkey int, ps_availqty int, primary key (ps_partkey, ps_suppkey));
create table lineitem (l_orderkey bigint, l_linenumber int, l_partkey int, l_suppkey int, l_quantity int, primary key (l_orderkey, l_linenumber));
-- One part in ten is a 'forest' part; two suppliers per part.
insert into part select result, if(result % 10 = 3, concat('forest ', result), concat('plain ', result)) from generate_series(1, 200000) g;
insert into partsupp select (result - 1) div 2 + 1, (result - 1) % 2 + 1, (result * 7919) % 100 from generate_series(1, 400000) g;
-- Part and supplier from independent hashes; supplier 3 has no partsupp row;
-- every 89th line has no part. About a quarter of the partsupp rows get no line.
insert into lineitem select (result - 1) div 4 + 1, (result - 1) % 4 + 1,
  if(result % 89 = 0, null, ((result * 48271) % 2147483647) % 200000 + 1),
  ((result * 69621) % 2147483647) % 3 + 1,
  (result * 1103515245 + 12345) % 50 + 1
  from generate_series(1, 600000) g;

-- All preserved rows: count(*) - count(q) of them are unmatched.
select count(*), count(q), sum(q), sum(ps_availqty), sum(if(q is null, ps_partkey * 3 + ps_suppkey, 0)) as unmatched_keys from (
  select ps_partkey, ps_suppkey, ps_availqty,
    (select sum(l_quantity) from lineitem where l_partkey = ps_partkey and l_suppkey = ps_suppkey) as q
  from partsupp where ps_partkey in (select p_partkey from part where p_name like 'forest%')) t;
-- The first preserved rows, matched and unmatched.
select ps_partkey, ps_suppkey, ps_availqty,
  (select sum(l_quantity) from lineitem where l_partkey = ps_partkey and l_suppkey = ps_suppkey) as q
from partsupp where ps_partkey in (select p_partkey from part where p_name like 'forest%')
order by ps_partkey, ps_suppkey limit 12;
-- Q20's own predicate, which drops the unmatched rows.
select count(*), sum(ps_availqty) from partsupp
where ps_partkey in (select p_partkey from part where p_name like 'forest%')
  and ps_availqty > (select 0.5 * sum(l_quantity) from lineitem where l_partkey = ps_partkey and l_suppkey = ps_suppkey);
-- No part qualifies: both builds are empty.
select count(*), count(q) from (
  select ps_partkey,
    (select sum(l_quantity) from lineitem where l_partkey = ps_partkey and l_suppkey = ps_suppkey) as q
  from partsupp where ps_partkey in (select p_partkey from part where p_name like 'absent%')) t;

set session optimizer_hints='runtimeFilter=1';
select count(*), count(q), sum(q), sum(ps_availqty), sum(if(q is null, ps_partkey * 3 + ps_suppkey, 0)) as unmatched_keys from (
  select ps_partkey, ps_suppkey, ps_availqty,
    (select sum(l_quantity) from lineitem where l_partkey = ps_partkey and l_suppkey = ps_suppkey) as q
  from partsupp where ps_partkey in (select p_partkey from part where p_name like 'forest%')) t;
select ps_partkey, ps_suppkey, ps_availqty,
  (select sum(l_quantity) from lineitem where l_partkey = ps_partkey and l_suppkey = ps_suppkey) as q
from partsupp where ps_partkey in (select p_partkey from part where p_name like 'forest%')
order by ps_partkey, ps_suppkey limit 12;
select count(*), sum(ps_availqty) from partsupp
where ps_partkey in (select p_partkey from part where p_name like 'forest%')
  and ps_availqty > (select 0.5 * sum(l_quantity) from lineitem where l_partkey = ps_partkey and l_suppkey = ps_suppkey);
select count(*), count(q) from (
  select ps_partkey,
    (select sum(l_quantity) from lineitem where l_partkey = ps_partkey and l_suppkey = ps_suppkey) as q
  from partsupp where ps_partkey in (select p_partkey from part where p_name like 'absent%')) t;
set session optimizer_hints=@join_domain_outer_tree_saved_hints;
drop database join_domain_outer_tree_bvt;
