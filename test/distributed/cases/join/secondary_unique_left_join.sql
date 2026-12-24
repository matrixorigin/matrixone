drop database if exists secondary_unique_left_join;
create database secondary_unique_left_join;
use secondary_unique_left_join;

create table l (k bigint);
create table u (id bigint not null, unique key uk_id (id));
insert into l values (1), (1), (2), (null);
insert into u values (1);

select count(*), sum(l.k) from l left join u on u.id = l.k;
select count(*), sum(l.k) from l;
select count(u.id) from l left join u on u.id = l.k;

create role secondary_unique_left_join_left;
grant select on table secondary_unique_left_join.l to secondary_unique_left_join_left;
create user secondary_unique_left_join_reader identified by '111' default role secondary_unique_left_join_left;
grant connect on account * to secondary_unique_left_join_left;
-- @session:id=1&user=sys:secondary_unique_left_join_reader&password=111
select count(*) from secondary_unique_left_join.l;
select count(*) from secondary_unique_left_join.l l left join secondary_unique_left_join.u u on u.id = l.k;
-- @session
drop user secondary_unique_left_join_reader;
drop role secondary_unique_left_join_left;

prepare keep_left from 'select count(*) from l left join u on u.id = l.k';
execute keep_left;
alter table u drop index uk_id;
insert into u values (1);
execute keep_left;
deallocate prepare keep_left;

create table c (a bigint not null, b bigint not null, unique key uk_ab (a, b));
insert into c values (1, 1), (1, 2);
select count(*) from l left join c on l.k = c.a;
select count(*) from l left join c on c.b = l.k and l.k = c.a;

drop database secondary_unique_left_join;
