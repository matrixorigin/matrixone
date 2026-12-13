-- @suite
-- @case
-- @desc: Quantified comparisons observe the original correlated aggregate rows.
-- @label:bvt
drop database if exists correlated_aggregate_membership;
create database correlated_aggregate_membership;
use correlated_aggregate_membership;
create table a(id int primary key, k int, w int, flag int default 0);
create table b(k int, x int, g int);
insert into a(id,k,w) values (1,1,7),(2,2,8),(3,3,1),(4,4,9),(5,null,null),(6,2,8);
insert into b values (1,7,1),(2,9,1),(4,null,2);

-- A missing key produces one NULL, not the empty set produced by GROUP BY.
select id,
    w not in (select max(x) from b where b.k=a.k) as implicit_group,
    w not in (select max(x) from b where b.k=a.k group by b.k) as explicit_group,
    w <> all (select max(x) from b where b.k=a.k having count(*)=0) as empty_input,
    w = any (select max(x) from b where b.k=a.k limit 1 offset 1) as no_rows
from a order by id;

-- A range can span several keys in one group. Keep duplicate outer rows separate.
select id,
    0 in (select count(*) from b where b.k<a.k) as zero_count,
    2 in (select count(*) from b where b.k<a.k group by g) as combined,
    2 in (select count(*) from b where b.k<a.k group by b.k) as separate,
    1 < any (select count(*) from b where b.k<a.k group by g having count(*)>1) as large_group
from a order by id;
select id from a where 2 in (select count(*) from b where b.k<a.k group by g) order by id;
select id from a where 1 in (select count(*) from b where b.k<a.k group by b.k order by b.k limit 1) order by id;

begin;
update a set flag=1 where w not in (select max(x) from b where b.k=a.k);
select id,flag from a order by id;
delete from a where w not in (select max(x) from b where b.k=a.k);
select id from a order by id;
rollback;
select id,flag from a order by id;
-- Repeated keys must retain their multiplicities. COUNT(x) skips NULL.
insert into b values (1,7,1),(1,null,1),(3,9,null);
select id, (select count(*) from b where b.k<a.k) as n from a order by id;
select id from a where 3 in (select count(x) from b where b.k<a.k group by g) order by id;

-- The same key is an input row inside SUM and a group output outside it.
select a.k, sum(case when 9 in (select min(b.x) from b where b.k=a.k) then 1 else 0 end) as hits,
    (select count(*) from b where b.k=a.k) as per_group
from a group by a.k order by a.k;
select a.k from a group by a.k
having sum(case when 9 in (
    select min(b.x) from b where b.k=a.k and a.id<6
    union all select max(b.x) from b where b.k=a.k and a.id=6
) then 1 else 0 end)>1
order by a.k;

-- Unmatched rows and unselected branches must not evaluate a throwing argument.
create table bounds(k int, x bigint);
insert into bounds values (1,7),(99,-9223372036854775808);
select id from a where w in (select max(abs(x)) from bounds where bounds.k=a.k) order by id;
select id, case when id<0 then w in (select max(abs(x)) from bounds where bounds.k>a.k) else true end as guarded from a order by id;
select id from a where w in (select max(abs(x)) from bounds where bounds.k>a.k) order by id;

-- The aggregate is safe, but its result is only needed for selected keys.
select id from a where w in (select abs(min(x)) from bounds where bounds.k=a.k group by bounds.k) order by id;
select o.k, case when o.k=1 then 7 in (select abs(min(i.x)) from bounds i where i.k=o.k group by i.k) else 0 end as guarded
from bounds o order by o.k;
select o.k, case when o.k=99 then 7 in (select abs(min(i.x)) from bounds i where i.k=o.k group by i.k) else 0 end as demanded
from bounds o order by o.k;

-- A pushed input filter must not evaluate the bad key before correlation.
select id from a where w in (select min(x) from bounds where bounds.k=a.k and abs(x)>0) order by id;
-- The correlated predicate can be inside the CTE rather than its consumer.
select id from a where 0 in (with q as (select x from b where b.k=a.k) select count(*) from q) order by id;

-- A non-scalar empty result must come from the original aggregate.
create table special(k int, v bigint unsigned, name varchar(8));
insert into special values (2,7,null),(3,1,'bad');
select id, 1 in (select bitmap_count(bitmap_construct_agg(v)) from special s where s.k=a.k) as bitmap_match
from a where id in (1,2) order by id;

-- The comparison can introduce a conversion after the result is bound.
select id, case when id=2 then id in (select min(name) from special s where s.k=a.k group by s.k) else 0 end as guarded
from a where id in (2,3) order by id;
select id, case when id=3 then id in (select min(name) from special s where s.k=a.k group by s.k) else 0 end as demanded
from a where id=3;

-- The aggregate itself can throw even when all its arguments are columns.
select id, case when id<0 then 1 in (select json_length(json_objectagg(name,v)) from special s where s.k=a.k) else 1 end as guarded
from a where id=2;
select id, 1 in (select json_length(json_objectagg(name,v)) from special s where s.k=a.k) as unmatched from a where id=1;
select id, case when id>0 then 1 in (select json_length(json_objectagg(name,v)) from special s where s.k=a.k) else 1 end as demanded
from a where id=2;
select count(*) from a;
drop database correlated_aggregate_membership;
