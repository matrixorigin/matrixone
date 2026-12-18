drop account if exists qp_restore_recipient;
drop publication if exists qp_restore_revoked;
drop publication if exists qp_restore_retained;
drop database if exists qp_restore_publisher;

create account qp_restore_recipient admin_name 'admin' identified by '111';
create database qp_restore_publisher;
create table qp_restore_publisher.orders(id int primary key);
insert into qp_restore_publisher.orders values (7);
create publication qp_restore_revoked database qp_restore_publisher query
    (select id from orders) account qp_restore_recipient;
create publication qp_restore_retained database qp_restore_publisher query
    (select id from orders) account qp_restore_recipient;

-- @session:id=2&user=qp_restore_recipient:admin&password=111
set global lower_case_table_names = 0;
-- @session

-- @session:id=1&user=qp_restore_recipient:admin&password=111
select @@lower_case_table_names;
drop snapshot if exists qp_restore_recipient_point;
create database qp_recovery_local;
create table qp_recovery_local.t(id int primary key);
insert into qp_recovery_local.t values (1);
create database qp_recovery_revoked from sys publication qp_restore_revoked;
create database qp_recovery_retained from sys publication qp_restore_retained;
select id from qp_recovery_revoked.qp_restore_revoked;
select id from qp_recovery_retained.qp_restore_retained;
create table qp_recovery_local.qp_restore_revoked(id int primary key);
insert into qp_recovery_local.qp_restore_revoked values (99);
create table qp_recovery_local.qp_restore_retained(id int primary key);
insert into qp_recovery_local.qp_restore_retained values (88);

use qp_recovery_revoked;
create view qp_recovery_local.Proxy as select id from qp_recovery_local.t;
create view qp_recovery_local.proxy as select id from qp_restore_revoked;
use qp_recovery_retained;
set view_security_type = 'INVOKER';
set sql_mode = 'NO_BACKSLASH_ESCAPES';
create view qp_recovery_local.from_retained as select id, 'path\to' as label from qp_restore_retained;
set sql_mode = default;
set view_security_type = 'DEFINER';
use qp_recovery_local;
create view from_revoked_chain as select id from proxy;
create view use_good as select id from Proxy;
select id from qp_recovery_local.proxy;
select id, hex(label) from qp_recovery_local.from_retained;
create snapshot qp_restore_recipient_point for account;
drop database qp_recovery_retained;
update qp_recovery_local.t set id = 2;
-- @session

alter publication qp_restore_revoked account drop qp_restore_recipient;

-- @session:id=1&user=qp_restore_recipient:admin&password=111
restore account qp_restore_recipient{snapshot='qp_restore_recipient_point'};
select id from qp_recovery_local.t;
select id from qp_recovery_retained.qp_restore_retained;
select id, hex(label) from qp_recovery_local.from_retained;
select json_extract_string(viewdef, '$.security_type') as security_type from mo_catalog.mo_tables
    where reldatabase = 'qp_recovery_local' and relname = 'from_retained';
select id from qp_recovery_local.use_good;
select id from qp_recovery_local.qp_restore_retained;
show databases like 'qp_recovery_revoked';
show full tables from qp_recovery_local;
create database qp_recovery_revoked from sys publication qp_restore_revoked;
drop snapshot qp_restore_recipient_point;
drop database qp_recovery_retained;
drop database qp_recovery_local;
-- @session

drop account qp_restore_recipient;
drop publication qp_restore_revoked;
drop publication qp_restore_retained;
drop database qp_restore_publisher;
