drop pitr if exists issue34633_pitr;
drop database if exists issue34633_db;
create database issue34633_db;
create pitr issue34633_pitr for database issue34633_db range 1 'd';
create table issue34633_db.t (id int primary key);
insert into issue34633_db.t values (1);
-- @sleep:1
-- @capture:issue34633_point
select date_format(current_timestamp(), '%Y-%m-%d %H:%i:%s');
-- @sleep:1
insert into issue34633_db.t values (2);
alter pitr issue34633_pitr range 1 'h';
restore database issue34633_db from pitr issue34633_pitr '{{issue34633_point}}';
select id from issue34633_db.t order by id;
drop pitr issue34633_pitr;
drop database issue34633_db;
