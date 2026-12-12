-- @case
-- @desc: A correlated implicit aggregate returns one comparison value per outer row.
-- @label:bvt
drop database if exists test_correlated_aggregate_membership;
create database test_correlated_aggregate_membership;
use test_correlated_aggregate_membership;
create table lhs(k int primary key, w int, flag int default 0);
create table rhs(k int, x int, g int default 1);
insert into lhs(k,w) values (1,7),(2,8),(3,1),(4,9),(5,null);
insert into rhs(k,x) values (1,7),(2,9),(4,null);

-- Missing key 3 and all-NULL group 4 both produce one NULL, unlike an empty set.
select k,
    w in (select max(x) from rhs where rhs.k=lhs.k) as member_value,
    w not in (select max(x) from rhs where rhs.k=lhs.k limit 1) as negated,
    w = any (select max(x) from rhs where rhs.k=lhs.k) as any_value_eq,
    w <> all (select max(x) from rhs where rhs.k=lhs.k) as all_value_ne
from lhs order by k;
select k from lhs where w not in (select max(x) from rhs where rhs.k=lhs.k) order by k;
begin;
update lhs set flag=1 where w not in (select max(x) from rhs where rhs.k=lhs.k);
select k,flag from lhs order by k;
rollback;
begin;
delete from lhs where w not in (select max(x) from rhs where rhs.k=lhs.k);
select k from lhs order by k;
rollback;

-- These cases can produce an empty set. NOT IN must be true even for a NULL left operand.
select k from lhs where w not in (select max(x) from rhs where rhs.k=lhs.k group by rhs.k) order by k;
select k from lhs where w not in (select max(x) from rhs where rhs.k=lhs.k having count(*)>0) order by k;
select k from lhs where w not in (select max(x) from rhs where rhs.k=lhs.k limit 0) order by k;

-- HAVING retains the empty group for keys 3 and 5, so both compare with NULL.
select k from lhs where w not in (select max(x) from rhs where rhs.k=lhs.k having count(*)=0) order by k;
begin;
delete from lhs where w not in (select max(x) from rhs where rhs.k=lhs.k having count(*)=0);
select k from lhs order by k;
rollback;

-- A range matches zero, one, or two distinct inner keys. Count the whole range.
truncate table lhs;
truncate table rhs;
insert into lhs(k,w) values (1,0),(2,1),(3,2),(4,1);
insert into rhs(k,x) values (1,7),(2,9);
select k from lhs where w in (select count(*) from rhs where rhs.k<lhs.k) order by k;
select k from lhs where w not in (select count(*) from rhs where rhs.k<lhs.k) order by k;
select k from lhs where w > any (select count(*) from rhs where rhs.k<lhs.k) order by k;
select k from lhs where w >= all (select count(*) from rhs where rhs.k<lhs.k) order by k;
begin;
update lhs set flag=1 where w in (select count(*) from rhs where rhs.k<lhs.k);
select k,flag from lhs order by k;
rollback;
-- GROUP BY g combines both matched keys, while GROUP BY x keeps them separate.
select k from lhs where w in (select count(*) from rhs where rhs.k<lhs.k group by g) order by k;
select k from lhs where w in (select count(*) from rhs where rhs.k<lhs.k group by x%2) order by k;
select k from lhs where w in (select count(*) from rhs where rhs.k<lhs.k group by x) order by k;
select k from lhs where w >= all (select count(*) from rhs where rhs.k<lhs.k group by g) order by k;
drop database test_correlated_aggregate_membership;
