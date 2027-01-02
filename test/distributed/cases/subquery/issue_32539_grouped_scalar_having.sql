--- @metacmp(false)
drop database if exists having_scalar_32539;
create database having_scalar_32539;
use having_scalar_32539;
-- Issue literal: exactly three source rows; do not conflate with the MySQL fixture.
create table t1 (col1 int, col2 varchar(5), col_t1 int);
insert into t1 values(10,'hello',10),(20,'hello',20),(30,'hello',30);
create table t2 (col1 int, col2 varchar(5), col_t2 int);
insert into t2 select * from t1;
insert into t2 values (10,'x',20),(10,'x',30),(10,'x',40);
select sum(col1) from t1
group by col_t1
having (select col_t1 from t2 where col_t1 = col_t2 order by col_t2 limit 1)
order by sum(col1);

-- MySQL 8.3.0 having.test fixture: the three extra rows only affect group 10.
delete from t2;
insert into t1 values (10,'bye',10),(10,'sam',10),(10,'bob',10);
insert into t2 select * from t1;
select sum(col1) from t1
group by col_t1
having (select col_t1 from t2 where col_t1 = col_t2 order by col_t2 limit 1)
order by sum(col1);

-- Groups 1/2 have nonzero values, 3 has zero, 4 has NULL, and 5 has no match.
create table grouped_rows (k int not null);
create table scalar_rows (k int not null, v int, d decimal(38,10), d256 decimal(39,10));
insert into grouped_rows values (1),(1),(2),(3),(4),(5);
insert into scalar_rows values (1,7,0.0000000001,'98765432109876543210987654321.1234567890'),(2,-7,-0.0000000001,-0.0000000001),(3,0,0,0),(4,null,null,null);
select g.k from grouped_rows g group by g.k
having (select s.v from scalar_rows s where s.k = g.k)
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.v from scalar_rows s where s.k = g.k) <> 0
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.d from scalar_rows s where s.k = g.k)
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.d from scalar_rows s where s.k = g.k) <> cast(0 as decimal(38,10))
order by g.k;

-- The first DECIMAL256 coefficient exceeds the DECIMAL128 physical range.
select g.k from grouped_rows g group by g.k
having (select s.d256 from scalar_rows s where s.k = g.k)
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.d256 from scalar_rows s where s.k = g.k) <> cast(0 as decimal(39,10))
order by g.k;

-- Fractional floats/decimals must not round to zero and the unsigned domain
-- extends beyond BIGINT SIGNED. The zero, NULL and missing groups stay filtered.
create table native_scalar_rows (k int not null, f float, d double, u bigint unsigned, dec64 decimal(9,4));
insert into native_scalar_rows values (1,1e-6,1e-12,9223372036854775809,0.0001),(2,-1e-6,-1e-12,1,-0.0001),(3,0,0,0,0),(4,null,null,null,null);
select g.k from grouped_rows g group by g.k
having (select s.f from native_scalar_rows s where s.k = g.k)
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.f from native_scalar_rows s where s.k = g.k) <> 0e0
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.d from native_scalar_rows s where s.k = g.k)
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.d from native_scalar_rows s where s.k = g.k) <> 0e0
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.u from native_scalar_rows s where s.k = g.k)
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.u from native_scalar_rows s where s.k = g.k) <> cast(0 as unsigned)
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.dec64 from native_scalar_rows s where s.k = g.k)
order by g.k;
select g.k from grouped_rows g group by g.k
having (select s.dec64 from native_scalar_rows s where s.k = g.k) <> cast(0 as decimal(9,4))
order by g.k;

-- HAVING reads the grouped outer v even when k is projected as v.
select a.k,
       (select count(*) from (select a.k as v, a.v as vv group by a.k, a.v having v is null) y) as n_null,
       (select count(*) from (select a.k as v, a.v as vv group by a.k, a.v having v is unknown) y) as n_unknown,
       (select count(*) from (select a.k as v, a.v as vv group by a.k, a.v having v is true) y) as n_true,
       (select count(*) from (select a.k as v, a.v as vv group by a.k, a.v having v is false) y) as n_false
from scalar_rows a order by a.k;
select a.k,
       (select count(*) from (select a.k as v, a.v as vv group by a.k, a.v with rollup having v is null) y) as n_null,
       (select count(*) from (select a.k as v, a.v as vv group by a.k, a.v with rollup having v is unknown) y) as n_unknown
from scalar_rows a order by a.k;

-- A zero-valued duplicate must still count toward the scalar cardinality error.
insert into scalar_rows values (1,0,0,0);
select g.k from grouped_rows g group by g.k
having (select s.v from scalar_rows s where s.k = g.k);
select g.k from grouped_rows g group by g.k
having (select s.v from scalar_rows s where s.k = g.k) <> 0;

-- An explicitly grouped empty outer input contributes no groups.
delete from grouped_rows;
select g.k from grouped_rows g group by g.k
having (select s.v from scalar_rows s where s.k = 2);
drop database having_scalar_32539;
