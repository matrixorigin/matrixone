drop pitr if exists issue34632_pitr;
drop database if exists issue34632_db;
create database issue34632_db;
create pitr issue34632_pitr for database issue34632_db range 1 'h';
create table issue34632_db.t (id int primary key);
insert into issue34632_db.t values (1);
set time_zone = '+00:00';
select sleep(1);
-- @capture:issue34632_point
select concat(date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s'), ' +00:00');
select id from issue34632_db.t {as of timestamp '{{issue34632_point}}'} order by id;
insert into issue34632_db.t values (2);
restore database issue34632_db from pitr issue34632_pitr '{{issue34632_point}}';
select id from issue34632_db.t order by id;
-- @regex("database +¦ +sys +¦ +issue34632_db +¦ +t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'issue34632_pitr'[}].*",true)
show recovery_window for database issue34632_db;
set time_zone = '+08:00';
select sleep(1);
-- @capture:issue34632_plus8_point
select concat(date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s'), ' +08:00');
select id from issue34632_db.t {as of timestamp '{{issue34632_plus8_point}}'} order by id;
insert into issue34632_db.t values (3);
restore database issue34632_db from pitr issue34632_pitr '{{issue34632_plus8_point}}';
select id from issue34632_db.t order by id;
drop pitr issue34632_pitr;
drop database issue34632_db;
