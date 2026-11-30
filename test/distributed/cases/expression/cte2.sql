drop database if exists cte_test;
create database cte_test;
use cte_test;
create table t1(a int);
insert into t1 values (1),(2);

-- view v1
create view v1 as
with
    c as (
        select * from  t1
    )
select
    *
from
    c;

select * from v1;

-- query 1
with
    c as (
        select * from t1
    )
select
    *
from
    (
        select * from c
        union all
        select * from v1
    ) as c_union
;


--view v2
create view v2 as
with
    v2 as (
        select a from t1
    )
select distinct
    *
from
    (
        select * from v2
    ) as v2_sub
;

select * from v2;



--view v3
create view v3 as
with
    v3 as (
        select a from t1
    )
select distinct
    *
from
    v3;

select * from v3;

-- The inner c is a separate declaration.
with c as (with c as (select 7 as a) select a from c) select a from c;

-- Both arms of an ordinary UNION read the physical t1.
with t1 as (select a from t1 union all select a + 10 from t1) select a from t1 order by a;

-- The plain inner t1 reads the enclosing declaration before the physical table.
with t1 as (select 99 as a) select a from (with t1 as (select a from t1) select a from t1) d;

-- A later sibling masks its name while binding picked, including in its nested WITH.
create view v_masked_cte as with picked as (
    with t1 as (select 7 as a) select a from t1
), t1 as (select 9 as a) select a from picked;
select a from v_masked_cte order by a;

create table cte_sink(a int);
insert into cte_sink with t1 as (select a + 20 as a from t1) select a from t1;
select a from cte_sink order by a;

prepare scope_sum from 'with t1 as (select a + ? as a from t1) select sum(a) as total from t1';
set @scope_delta = 4;
execute scope_sum using @scope_delta;
set @scope_delta = 1;
execute scope_sum using @scope_delta;
deallocate prepare scope_sum;

drop database if exists cte_test;
