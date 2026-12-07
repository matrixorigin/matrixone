create account cdc_scope_tenant admin_name 'admin' identified by '111';
-- @session:id=2&user=cdc_scope_tenant:admin&password=111
create database cdc_scope_src;
create table cdc_scope_src.t (id int primary key);
use cdc_scope_src;
create pitr cdc_scope_db_pitr for database cdc_scope_src range 3 'h';
create cdc cdc_scope_wide 'mysql://cdc_scope_tenant#admin:111@127.0.0.1:6001' 'matrixone' 'mysql://cdc_scope_tenant#admin:111@127.0.0.1:6001' '*.*' {'Level'='account','NoFull'='true'} internal;
-- @session
select count(*) as coverage_rows from mo_catalog.mo_cdc_task where task_name = 'cdc_scope_wide';
select count(*) as daemon_rows from mo_task.sys_daemon_task where task_type = 'CreateCdc' and account_id = (select account_id from mo_catalog.mo_account where account_name = 'cdc_scope_tenant');
-- @session:id=2&user=cdc_scope_tenant:admin&password=111
drop pitr cdc_scope_db_pitr;
drop database cdc_scope_src;
-- @session
drop account cdc_scope_tenant;
