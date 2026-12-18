drop database if exists mv_hidden_state;
create database mv_hidden_state;
use mv_hidden_state;

-- A second 10 changes only hidden state in both views. Wait for key 3 from
-- the same commit so the next delta cannot be folded into that refresh.
create table readings(id int primary key, k int, v int);
insert into readings values (1,1,10),(2,2,20);
create materialized view mv_keys refresh fast on change as select distinct k from readings;
create materialized view mv_avg refresh fast on change as select k,avg(v) as m from readings group by k;
-- @wait_expect(2, 30)
select (select count(*) from mv_keys)=2 and (select count(*) from mv_avg)=2 as initial_keys;
insert into readings values (3,1,10),(4,3,30);
-- @wait_expect(2, 30)
select (select count(*) from mv_keys)=3 and (select count(*) from mv_avg)=3 as duplicate_applied;
update readings set k=4,v=40 where id=2;
-- @wait_expect(2, 30)
select count(*)=3 and sum(k=4)=1 and sum(k=2)=0 as moved_key from mv_keys;
insert into readings values (5,1,40);
-- @wait_expect(2, 30)
select m=(select avg(v) from readings where k=1) as matches_source from mv_avg where k=1;
delete from readings;
-- @wait_expect(2, 30)
select (select count(*) from mv_keys)=0 and (select count(*) from mv_avg)=0 as empty_views;
drop database mv_hidden_state;
