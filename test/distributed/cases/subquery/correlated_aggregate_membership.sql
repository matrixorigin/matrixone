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
-- A joined write must use the same outer rows as its SELECT. Duplicate
-- matches cannot multiply COUNT, and a missing key can survive HAVING.
create table pick (k int);
insert into pick values (1),(2),(2),(3);
select distinct l.k from lhs l join pick p on p.k=l.k
where l.w in (select count(*) from rhs r where r.k=l.k having count(*)>0) order by l.k;
begin;
update lhs l join pick p on p.k=l.k set l.flag=1
where l.w in (select count(*) from rhs r where r.k=l.k having count(*)>0);
select k,flag from lhs order by k;
delete l from lhs l join pick p on p.k=l.k
where l.w not in (select max(x) from rhs r where r.k=l.k having count(*)=0);
select k,flag from lhs order by k;
rollback;
select k,flag from lhs order by k;

-- Each execution must apply the current parameter to the joined write.
prepare delete_member from 'delete l from lhs l join pick p on p.k=l.k where l.k>? and l.w in (select count(*) from rhs r where r.k=l.k having count(*)>0)';
set @skip_k=2;
set @min_k=1;
begin;
execute delete_member using @skip_k;
select k from lhs order by k;
execute delete_member using @min_k;
select k from lhs order by k;
rollback;
deallocate prepare delete_member;

-- GROUP BY g combines both matched keys, while GROUP BY x keeps them separate.
select k from lhs where w in (select count(*) from rhs where rhs.k<lhs.k group by g) order by k;
select k from lhs where w in (select count(*) from rhs where rhs.k<lhs.k group by x%2) order by k;
select k from lhs where w in (select count(*) from rhs where rhs.k<lhs.k group by x) order by k;
select k from lhs where w >= all (select count(*) from rhs where rhs.k<lhs.k group by g) order by k;

-- The final expression runs on the implicit row, even with ORDER BY.
-- An empty table and a missing key both exercise null extension.
truncate table rhs;
select k, w in (select coalesce(max(x),0) from rhs where rhs.k=lhs.k) as plain_result,
    w in (select coalesce(max(x),0) from rhs where rhs.k=lhs.k order by 1) as sorted_result,
    w = any (select distinct coalesce(max(x),0) from rhs where rhs.k=lhs.k order by 1 limit 1) as page_result
from lhs order by k;
-- A scalar sort key adds a join above the aggregate. The empty group
-- still supplies one value to IN and one NULL to NOT IN.
select k,
    w in (select coalesce(max(x),0) from rhs r where r.k=lhs.k order by (select count(*) from rhs s)) as nested_key,
    w not in (select max(x) from rhs r where r.k=lhs.k order by (select count(*) from rhs s)) as negated,
    (w,w) in (select count(*),coalesce(max(x),0) from rhs r where r.k=lhs.k) as tuple_result
from lhs order by k;
begin;
update lhs set flag=1 where w in
    (select coalesce(max(x),0) from rhs r where r.k=lhs.k order by (select count(*) from rhs s));
delete from lhs where w not in
    (select max(x) from rhs r where r.k=lhs.k order by (select count(*) from rhs s));
select k,flag from lhs order by k;
rollback;

insert into rhs(k,x) values (2,1),(3,null);
-- A non-scalar result in the sort key must still raise the cardinality error.
select k from lhs where w in
    (select max(x) from rhs r where r.k=lhs.k order by (select s.x from rhs s));
select k, w not in (select count(*)+1 from rhs where rhs.k=lhs.k order by count(*)) as hidden_key,
    w <> all (select coalesce(max(x),0) from rhs where rhs.k=lhs.k order by 1) as different
from lhs order by k;
-- Complete the group before evaluating an expression used as a hidden sort key.
select k from lhs where w in
    (select count(*)+1 from rhs where rhs.k=lhs.k order by count(*)+2 limit 1) order by k;
prepare sorted_member from 'select k from lhs where w in (select coalesce(max(x),0) from rhs where rhs.k=lhs.k order by sum(x)+?) and k>? order by k';
set @sort_delta=5;
set @min_k=1;
execute sorted_member using @sort_delta,@min_k;
deallocate prepare sorted_member;
begin;
update lhs set flag=1 where w in (select coalesce(max(x),0) from rhs where rhs.k=lhs.k order by 1);
select k,flag from lhs order by k;
delete from lhs where w in (select coalesce(max(x),0) from rhs where rhs.k=lhs.k order by 1);
select k from lhs order by k;
rollback;

-- DISTINCT must operate after the range is aggregated for each outer key.
select k, w in (select distinct count(*) from rhs where rhs.k<lhs.k having count(*)>0 order by 1) as is_member
from lhs order by k;
drop database test_correlated_aggregate_membership;
