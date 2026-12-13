-- @case
-- @desc: Correlated filters define the input of each window before ranking
-- @label:bvt
drop database if exists test_correlated_window;
create database test_correlated_window;
use test_correlated_window;
create table probes(id int primary key, k int, w int, hit int default 0);
create table vals(v int primary key, g int);
insert into probes(id,k,w) values (1,1,1),(2,2,3),(3,3,1),(4,1,2),(5,null,1),(6,2,null);
insert into vals values (1,1),(2,2),(3,1);

-- For k=1 the ranks are 1,2. For k=2 the only rank is 1. The rest are empty.
select p.id,
    p.w in (select row_number() over(order by v) from vals where v>p.k) as hit_in,
    p.w > any (select row_number() over(order by v) from vals where v>p.k) as hit_any,
    p.w > all (select row_number() over(order by v) from vals where v>p.k) as hit_all
from probes p order by p.id;

-- Preserve both the original partitions and the equality key.
select p.id from probes p where p.w in (
    select row_number() over(order by v) from vals where g=p.k
) order by p.id;
select p.id from probes p where (p.w,p.k) in (
    select row_number() over(order by v), row_number() over(partition by g order by v)
    from vals where v>p.k
) order by p.id;

-- An empty input still produces the implicit aggregate row. LIMIT 0 removes it.
select p.id,
    1 in (select row_number() over() from vals where g=p.k having count(*)>=0) as implicit_group,
    p.w in (select row_number() over(order by v) from vals where v>p.k limit 0) as empty_page
from probes p where p.id in (3,5,6) order by p.id;

-- A missing explicit group gives a NULL scalar, including COUNT used only in HAVING.
select p.id,
    (select row_number() over() from vals where g=p.k group by g having count(*)>1) as rn,
    (select count(*) from vals where g=p.k group by g) as grouped_count
from probes p order by p.id;

-- Inlining the function references one bound subquery twice.
create function window_hit(x bool) returns int language sql as 'case when $1 then 1 when not $1 then 0 else 2 end';
select p.id, window_hit(p.w in (select row_number() over(order by v) from vals where v>p.k)) as hit
from probes p order by p.id;
drop function window_hit(bool);

-- A missing LEFT input cannot be substituted with its preserved counterpart.
select p.id from probes p left join vals v on p.k=v.g and v.v=1
where v.g in (select g from vals where g=p.k) order by p.id;

-- Verify the actual keys written, including both occurrences of k=1.
begin;
update probes set hit=1 where w in (select row_number() over(order by v) from vals where v>probes.k);
select id from probes where hit=1 order by id;
rollback;
begin;
delete from probes where w in (select row_number() over(order by v) from vals where v>probes.k);
select id from probes order by id;
rollback;
select count(*),sum(hit) from probes;
drop database test_correlated_window;
