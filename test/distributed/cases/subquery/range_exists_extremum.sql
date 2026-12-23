drop database if exists range_exists_extremum;
create database range_exists_extremum;
use range_exists_extremum;

create table outer_keys (k bigint);
create table inner_keys (k bigint);
insert into outer_keys values (0),(1),(1),(2),(3),(null);
insert into outer_keys select null from generate_series(1,506) g;
insert into inner_keys values (1),(1),(2),(null);
insert into inner_keys select null from generate_series(1,508) g;

select count(*), sum(q.k) from outer_keys q where exists (select 1 from inner_keys t where t.k > q.k);
select count(*), sum(q.k) from outer_keys q where exists (select 1 from inner_keys t where q.k <= t.k);
select count(*), sum(q.k) from outer_keys q where exists (select 1 from inner_keys t where t.k < q.k);
select count(*), sum(q.k) from outer_keys q where exists (select 1 from inner_keys t where q.k >= t.k);

prepare range_query from 'select count(*), sum(q.k) from outer_keys q where exists (select 1 from inner_keys t where t.k > q.k)';
execute range_query;
insert into inner_keys values (4);
execute range_query;
delete from inner_keys where k = 4;
execute range_query;

begin;
update inner_keys set k = 5 where k = 2;
execute range_query;
rollback;
execute range_query;

update inner_keys set k = null where k is not null;
execute range_query;
delete from inner_keys;
execute range_query;
deallocate prepare range_query;

drop database range_exists_extremum;
