# issue #30371: ALTER SEQUENCE in a session that never called NEXTVAL must
# not reset is_called to false; otherwise the next NEXTVAL replays the last
# issued value and sequence-backed default inserts fail with duplicate key.
drop database if exists issue30371;
create database issue30371;
use issue30371;

create sequence seq_cs_01 as bigint increment by 1 start with 1;
create table t_cs_01(id bigint primary key default nextval('seq_cs_01'), v int);
insert into t_cs_01(v) values (10);
select id,v from t_cs_01;
select * from seq_cs_01;

-- @session:id=1
use issue30371;
alter sequence seq_cs_01 increment by 2;
select * from seq_cs_01;
-- @session

insert into t_cs_01(v) values (20);
select id,v from t_cs_01;
select * from seq_cs_01;

-- a never-issued sequence must still return its start value after a
-- cross-session alter
create sequence seq_cs_02 as bigint;
-- @session:id=2
use issue30371;
alter sequence seq_cs_02 increment by 5;
select * from seq_cs_02;
-- @session
select nextval('seq_cs_02');
select nextval('seq_cs_02');

-- same-session alter behavior is unchanged: the next value keeps advancing
create sequence seq_cs_03 as bigint;
create table t_cs_03(id bigint primary key default nextval('seq_cs_03'), v int);
insert into t_cs_03(v) values (10);
alter sequence seq_cs_03 increment by 2;
insert into t_cs_03(v) values (20);
select id,v from t_cs_03;

-- Only NEXTVAL advances the last issued position. A wide increment must
-- exhaust instead of reusing the existing primary key.
create sequence edge as int minvalue 1 maxvalue 10 start 3 no cycle;
create table issued(id int primary key);
insert into issued values (nextval('edge'));
alter sequence edge increment by 4294967296;
insert into issued values (nextval('edge'));
alter sequence edge cycle;
insert into issued values (nextval('edge'));
select id from issued order by id;

-- A replacement belongs to the DDL transaction until commit. A rollback
-- restores the old generation, whose allocations remain autonomous.
set autocommit=0;
alter sequence edge increment by 2;
select nextval('edge') as v;
rollback;
set autocommit=1;
select nextval('edge') as v;
set autocommit=0;
alter sequence edge increment by 2;
select setval('edge',4,true) as v;
commit;
set autocommit=1;
select nextval('edge') as v;

alter sequence edge start 0;
select setval('edge',999999999999999999999,true) as v;
select currval('edge') as v;
prepare p from 'alter sequence if exists edge increment by 1';
drop sequence edge;
execute p;
deallocate prepare p;

drop database issue30371;
