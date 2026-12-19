drop snapshot if exists hist_cdc_sp;
drop snapshot if exists hist_clean_sp;
drop account if exists hist_cdc;
drop account if exists hist_clean;
create account hist_cdc admin_name 'admin' identified by '111';
create account hist_clean admin_name 'admin' identified by '111';
-- @session:id=1&user=hist_cdc:admin&password=111
create database src;
create table src.t(id int primary key);
insert into src.t values (1);
create pitr hist_cdc_p for account range 3 'h';
create cdc hist_cdc_task 'mysql://hist_cdc#admin:111@127.0.0.1:6001' 'matrixone' 'mysql://hist_cdc#admin:111@127.0.0.1:6001' 'src.t:src.sink' {'Level'='table','NoFull'='true','Frequency'='1h'} internal;
-- @session
-- @session:id=2&user=hist_clean:admin&password=111
create database src;
create table src.t(id int primary key);
insert into src.t values (1);
create pitr hist_clean_p for account range 3 'h';
-- @session
-- Both tenants share a recovery time, but only one owns a CDC task.
create snapshot hist_cdc_sp for account hist_cdc;
create snapshot hist_clean_sp for account hist_clean;
set time_zone = 'SYSTEM';
-- @sleep:1
-- @capture:hist_point
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s');
-- @sleep:1
-- Reject both restores before mutation even after dropping the task.
-- @session:id=1&user=hist_cdc:admin&password=111
drop cdc hist_cdc_task;
update src.t set id = 2;
-- @session
restore account hist_cdc{snapshot='hist_cdc_sp'};
-- @session:id=1&user=hist_cdc:admin&password=111
select id from src.t;
set time_zone = 'SYSTEM';
restore from pitr hist_cdc_p '{{hist_point}}';
select id from src.t;
drop pitr hist_cdc_p;
-- @session
-- Another tenant's historical task must not block either restore.
-- @session:id=2&user=hist_clean:admin&password=111
update src.t set id = 2;
-- @session
restore account hist_clean{snapshot='hist_clean_sp'};
-- @session:id=2&user=hist_clean:admin&password=111
select id from src.t;
update src.t set id = 3;
set time_zone = 'SYSTEM';
restore from pitr hist_clean_p '{{hist_point}}';
select id from src.t;
drop pitr hist_clean_p;
-- @session
drop snapshot hist_cdc_sp;
drop account hist_cdc;
drop snapshot hist_clean_sp;
drop account hist_clean;
