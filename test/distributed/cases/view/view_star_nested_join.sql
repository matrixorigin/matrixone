-- @label:bvt
drop database if exists view_star_nested_join;
create database view_star_nested_join;
use view_star_nested_join;

create table a(k int, aid int);
create table b(k int, bid int);
create table c(k int, cid int);
insert into a values (1, 1), (9, 9);
insert into b values (1, 2);
insert into c values (1, 3), (2, 4);
create table target(id int primary key, touched int);
insert into target values (3, 0), (4, 0);

-- The outer join must exclude the unmatched row from c.
select * from a natural join (b natural right join c) order by cid;
create view v_right as select * from a natural join (b natural right join c);
select * from v_right order by cid;
update target set touched = 1 where id in (select cid from v_right);
select * from target order by id;
delete from target where id in (select cid from v_right);
select * from target order by id;

-- A star in another query block also triggers view expansion.
create view v_exists as
select aid, bid, cid from a natural join (b natural right join c)
where exists (select * from b);
select * from v_exists order by cid;

-- The outer left join must preserve the unmatched row from a.
create view v_left as select * from a natural left join (b natural join c);
select * from v_left order by aid;

-- Each join condition must stay attached to its own join.
create view v_using as select * from a join (b join c using (k)) using (k);
select * from v_using order by cid;
create view v_on as
select aid, bid, cid from a join (b join c on b.k = c.k) on a.k = b.k
where exists (select * from b);
select * from v_on order by cid;

drop database view_star_nested_join;
