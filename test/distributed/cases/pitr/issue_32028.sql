set @issue32028_tz = @@time_zone;
drop pitr if exists issue32028_pitr;
drop database if exists issue32028_db;
create database issue32028_db;
use issue32028_db;
create table src (id int primary key);
create pitr issue32028_pitr for database issue32028_db range 1 'h';
insert into src values (1);
set time_zone = '+00:00';
-- @sleep:1
-- @capture:issue32028_utc
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s.%f');
-- @capture:issue32028_plus8
select date_format(date_add('{{issue32028_utc}}', interval 8 hour), '%Y-%m-%d %H:%i:%s.%f');
insert into src values (2);
set time_zone = '+08:00';
-- Keep JDBC from rewriting the TIMESTAMP hint as a time escape.
data branch create table b_utc from src {/* MO */ timestamp = '{{issue32028_utc}}'};
data branch create table b_z from src {/* MO */ timestamp = '{{issue32028_utc}}Z'};
data branch create table b_offset from src {/* MO */ timestamp = '{{issue32028_plus8}}+08:00'};
select id from b_utc order by id;
select id from b_z order by id;
select id from b_offset order by id;
drop table b_utc, b_z, b_offset;
data branch create table b_invalid from src {/* MO */ timestamp = '2100-01-01 08:00:00+08:00'};
restore database issue32028_db table src from pitr issue32028_pitr '{{issue32028_utc}}Z';
select id from src order by id;
insert into src values (3);
restore database issue32028_db table src from pitr issue32028_pitr '{{issue32028_plus8}}';
select id from src order by id;
insert into src values (4);
set time_zone = '+00:00';
restore database issue32028_db table src from pitr issue32028_pitr '{{issue32028_plus8}}+08:00';
select id from src order by id;
-- @regex("internal error: input timestamp 2000-01-01T00:00:00Z .*default session time zone.*valid window.*",true)
restore database issue32028_db table src from pitr issue32028_pitr '2000-01-01 08:00:00+08:00';
set time_zone = @issue32028_tz;
drop pitr issue32028_pitr;
drop database issue32028_db;
