-- A join's build keys may reject rows in its probe scan only when the join never
-- outputs an unmatched probe row: INNER, SEMI and right ANTI. TPC-H Q21's shape
-- at this size gives its supplier, NOT EXISTS and EXISTS joins builds beyond the
-- exact IN limit, so their probe scans take the build keys instead. Every
-- result must match the same query with runtime filters disabled, including
-- NULL keys, the residual inequality and an empty build.
drop database if exists join_build_domain_bvt;
create database join_build_domain_bvt;
use join_build_domain_bvt;
set @join_build_domain_saved_hints=@@session.optimizer_hints;
create table nation (n_nationkey int primary key, n_name varchar(25));
create table supplier (s_suppkey int primary key, s_name varchar(25), s_nationkey int);
create table orders (o_orderkey bigint primary key, o_orderstatus char(1));
create table lineitem (l_orderkey bigint, l_linenumber int, l_suppkey int, l_commitdate date, l_receiptdate date, primary key (l_orderkey, l_linenumber));
insert into nation select result, if(result = 20, 'SAUDI ARABIA', concat('N', result)) from generate_series(0, 24) g;
insert into supplier select result, concat('Supplier#', lpad(result, 9, '0')), (result * 13) % 25 from generate_series(1, 2000) g;
insert into orders select result, if((result * 31) % 2 = 0, 'F', 'O') from generate_series(1, 250000) g;
-- Four lines per order; supplier and lateness from independent hashes; every
-- 97th line has no supplier.
insert into lineitem select (result - 1) div 4 + 1, (result - 1) % 4 + 1,
  if(result % 97 = 0, null, ((result * 48271) % 2147483647) % 2000 + 1),
  date_add('1995-01-01', interval (((result * 1103515245 + 12345) % 2147483647) % 100) day),
  date_add('1995-01-01', interval (((result * 69621) % 2147483647) % 61) day)
  from generate_series(1, 1000000) g;

-- TPC-H Q21.
select s_name, count(*) as numwait from supplier, lineitem l1, orders, nation
where s_suppkey = l1.l_suppkey and o_orderkey = l1.l_orderkey and o_orderstatus = 'F' and l1.l_receiptdate > l1.l_commitdate
  and exists (select * from lineitem l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey)
  and not exists (select * from lineitem l3 where l3.l_orderkey = l1.l_orderkey and l3.l_suppkey <> l1.l_suppkey and l3.l_receiptdate > l3.l_commitdate)
  and s_nationkey = n_nationkey and n_name = 'SAUDI ARABIA'
group by s_name order by numwait desc, s_name limit 10;
-- Each subquery join alone.
select count(*), sum(l1.l_orderkey) from supplier, lineitem l1, nation
where s_suppkey = l1.l_suppkey and s_nationkey = n_nationkey and n_name = 'SAUDI ARABIA'
  and exists (select * from lineitem l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey);
select count(*), sum(l1.l_orderkey) from supplier, lineitem l1, nation
where s_suppkey = l1.l_suppkey and s_nationkey = n_nationkey and n_name = 'SAUDI ARABIA' and l1.l_receiptdate > l1.l_commitdate
  and not exists (select * from lineitem l3 where l3.l_orderkey = l1.l_orderkey and l3.l_suppkey <> l1.l_suppkey and l3.l_receiptdate > l3.l_commitdate);
-- No supplier qualifies: every build is empty.
select count(*) from supplier, lineitem l1, nation
where s_suppkey = l1.l_suppkey and s_nationkey = n_nationkey and n_name = 'NOWHERE'
  and not exists (select * from lineitem l3 where l3.l_orderkey = l1.l_orderkey and l3.l_suppkey <> l1.l_suppkey);

set session optimizer_hints='runtimeFilter=1';
select s_name, count(*) as numwait from supplier, lineitem l1, orders, nation
where s_suppkey = l1.l_suppkey and o_orderkey = l1.l_orderkey and o_orderstatus = 'F' and l1.l_receiptdate > l1.l_commitdate
  and exists (select * from lineitem l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey)
  and not exists (select * from lineitem l3 where l3.l_orderkey = l1.l_orderkey and l3.l_suppkey <> l1.l_suppkey and l3.l_receiptdate > l3.l_commitdate)
  and s_nationkey = n_nationkey and n_name = 'SAUDI ARABIA'
group by s_name order by numwait desc, s_name limit 10;
select count(*), sum(l1.l_orderkey) from supplier, lineitem l1, nation
where s_suppkey = l1.l_suppkey and s_nationkey = n_nationkey and n_name = 'SAUDI ARABIA'
  and exists (select * from lineitem l2 where l2.l_orderkey = l1.l_orderkey and l2.l_suppkey <> l1.l_suppkey);
select count(*), sum(l1.l_orderkey) from supplier, lineitem l1, nation
where s_suppkey = l1.l_suppkey and s_nationkey = n_nationkey and n_name = 'SAUDI ARABIA' and l1.l_receiptdate > l1.l_commitdate
  and not exists (select * from lineitem l3 where l3.l_orderkey = l1.l_orderkey and l3.l_suppkey <> l1.l_suppkey and l3.l_receiptdate > l3.l_commitdate);
select count(*) from supplier, lineitem l1, nation
where s_suppkey = l1.l_suppkey and s_nationkey = n_nationkey and n_name = 'NOWHERE'
  and not exists (select * from lineitem l3 where l3.l_orderkey = l1.l_orderkey and l3.l_suppkey <> l1.l_suppkey);
set session optimizer_hints=@join_build_domain_saved_hints;
drop database join_build_domain_bvt;
