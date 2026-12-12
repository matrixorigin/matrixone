-- Issue #34329: INSERT ... SELECT ... ORDER BY ... ON DUPLICATE KEY UPDATE
-- with omitted columns that have string or float defaults.
drop database if exists odku_ordered_select_defaults;
create database odku_ordered_select_defaults;
use odku_ordered_select_defaults;

create table dest (id int primary key, tally int, note varchar(12) default 'destination');
create table src (source_id int primary key, delta int);
insert into dest values (1, 10, 'keep'), (3, 80, 'untouched');
insert into src values (1, 8), (2, 24), (4, 0);
insert into dest(id, tally)
select source_id, delta from src where delta > 0 order by source_id
on duplicate key update tally = tally + values(tally);
select * from dest order by id;

create table dest2 (id int primary key, tally int, c char(12) default 'cc', f float default 1.5, d decimal(10,2) default 2.25);
insert into dest2(id, tally) values (1, 1);
insert into dest2(id, tally)
select source_id, delta from src order by source_id desc
on duplicate key update tally = tally + values(tally);
select * from dest2 order by id;

drop database odku_ordered_select_defaults;

-- Teardown check: the case database must not survive the case, so a second
-- run on the same instance starts from the same state (#34329 review).
select count(*) as leftover_databases from information_schema.schemata
where schema_name = 'odku_ordered_select_defaults';
show databases like 'odku_ordered_select_defaults';
