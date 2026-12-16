-- @case
-- @desc: Apply correlated WHERE before grouping and count HAVING witnesses per outer tuple
-- @label:bvt
drop database if exists test_correlated_grouped_exists;
create database test_correlated_grouped_exists;
use test_correlated_grouped_exists;
create table outer_t(k int);
create table inner_t(k int, g int);
insert into outer_t values (1),(2),(3),(4),(null);
insert into inner_t values (1,1),(2,1),(3,1);

select count(*) from outer_t o where exists (
    select max(k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2
);
select o.k from outer_t o where exists (
    select max(k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2
) order by o.k;
select o.k from outer_t o where not exists (
    select max(k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2
) order by o.k;

select o.k from outer_t o where exists (
    select count(*) from inner_t i where i.k < o.k having count(*) = 0 and min(1) is null
) order by o.k;
select count(*) from outer_t o where exists (
    select count(*) from inner_t i where i.k < o.k
);
create table huge(k int, v decimal(38,0));
insert into huge values (1,99999999999999999999999999999999999999),(1,99999999999999999999999999999999999999);
select count(*) from outer_t o where exists (
    select sum(h.v) from huge h where h.k = o.k group by h.k having sum(h.v) > 0 limit 0
);
select count(*) from outer_t o where not exists (
    select sum(h.v) from huge h where h.k = o.k having sum(h.v) > 0 limit 0 offset 7
);

create table outer_many (id int primary key, k int, t int);
create table inner_many (k int, t int, g int);
insert into outer_many values (1,3,10),(2,3,10),(3,3,20),(4,4,10),(5,3,null),(6,null,10),(7,1,10);
insert into inner_many values (1,10,null),(2,10,null),(2,10,9),(3,10,9),(1,20,null),(1,null,null),(2,null,null);

select o.id from outer_many o where exists (
    select max(i.k) from inner_many i where i.k < o.k and i.t <=> o.t group by i.g having count(*) >= 2 limit 1
) order by o.id;
select o.id from outer_many o where exists (
    select max(i.k) from inner_many i where i.k < o.k and i.t <=> o.t group by i.g having count(*) >= 2 limit 1 offset 1
) order by o.id;
select o.id from outer_many o where exists (
    select max(i.k) from inner_many i where i.t = o.t group by i.g having count(*) >= 2
) order by o.id;

truncate table inner_t;
select count(*) from outer_t o where not exists (
    select 1 from inner_t i where i.k < o.k group by i.g
);
select count(*) from outer_t o where exists (
    select count(*) from inner_t i where i.k < o.k having count(*) = 0
);
drop database test_correlated_grouped_exists;
