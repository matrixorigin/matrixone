drop pitr if exists issue34633_pitr;
drop database if exists issue34633_db;
create database issue34633_db;
create pitr issue34633_pitr for database issue34633_db range 1 'd';
-- @capture:issue34633_before_table
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
create table issue34633_db.t (id int primary key);
insert into issue34633_db.t values (1);
-- @sleep:1
-- @capture:issue34633_point
select date_format(current_timestamp(), '%Y-%m-%d %H:%i:%s');
-- @sleep:1
insert into issue34633_db.t values (2);
alter pitr issue34633_pitr range 1 'h';
-- @ignore:4
show recovery_window for database issue34633_db;
insert into issue34633_db.t values (3);
-- @capture:issue34633_new_point
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
restore database issue34633_db from pitr issue34633_pitr '{{issue34633_point}}';
select id from issue34633_db.t order by id;
restore database issue34633_db from pitr issue34633_pitr '{{issue34633_new_point}}';
select id from issue34633_db.t order by id;
-- @regex("internal error: database 'issue34633_db' table 't' does not exists at timestamp: [0-9-]+ [0-9:]+",true)
restore database issue34633_db table t from pitr issue34633_pitr '{{issue34633_before_table}}';
drop pitr issue34633_pitr;
drop database issue34633_db;
