drop account if exists recovery_case_34634;
create account recovery_case_34634 admin_name 'admin' identified by '111';

-- @session:id=1&user=recovery_case_34634:admin&password=111
set global lower_case_table_names = 0;
-- @session

-- @session:id=2&user=recovery_case_34634:admin&password=111
select @@lower_case_table_names;
set time_zone = 'SYSTEM';
drop pitr if exists recovery_case_p;
drop pitr if exists recovery_mixed_p;
drop snapshot if exists recovery_case_s;
drop snapshot if exists recovery_mixed_s;
drop database if exists recovery_case_db;
drop database if exists RecoveryMixedDb;

create database recovery_case_db;
create table recovery_case_db.TT (id int primary key);
create table recovery_case_db.tt (id int primary key);
insert into recovery_case_db.TT values (1);
insert into recovery_case_db.tt values (2);
create snapshot Recovery_Case_S for database recovery_case_db;
-- @ignore:4
show recovery_window for table recovery_case_db TT;
create pitr Recovery_Case_P for database recovery_case_db range 1 'h';
-- Allow a full second before and after the captured second-precision PITR timestamp.
-- @sleep:1
-- @capture:recovery_case_time
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s');
-- @sleep:1
update recovery_case_db.TT set id = 11;
update recovery_case_db.tt set id = 12;
restore database recovery_case_db table TT from pitr RECOVERY_CASE_P '{{recovery_case_time}}';
select id from recovery_case_db.TT;
select id from recovery_case_db.tt;

update recovery_case_db.TT set id = 111;
update recovery_case_db.tt set id = 112;
restore table recovery_case_db.`TT`{snapshot="RECOVERY_CASE_S"};
select id from recovery_case_db.TT;
select id from recovery_case_db.tt;

-- An exact spelling absent from history must not fall back to a lowercase match.
restore table recovery_case_db.`Tt`{snapshot="recovery_case_s"};
-- @regex("internal error: database 'recovery_case_db' table 'Tt' does not exists at timestamp: [0-9-]+ [0-9:]+",true)
restore database recovery_case_db table Tt from pitr recovery_case_p '{{recovery_case_time}}';
select id from recovery_case_db.TT;
select id from recovery_case_db.tt;

create database `RecoveryMixedDb`;
create table RecoveryMixedDb.MixedTable (id int primary key);
insert into `RecoveryMixedDb`.`MixedTable` values (3);
create snapshot recovery_mixed_s for database `RecoveryMixedDb`;
-- @ignore:4
show recovery_window for database `RecoveryMixedDb`;
create pitr recovery_mixed_p for database RecoveryMixedDb range 1 'h';
update `RecoveryMixedDb`.`MixedTable` set id = 33;
restore database `RecoveryMixedDb`{snapshot="recovery_mixed_s"};
select id from `RecoveryMixedDb`.`MixedTable`;

drop pitr recovery_case_p;
drop pitr recovery_mixed_p;
drop snapshot recovery_case_s;
drop snapshot recovery_mixed_s;
drop database recovery_case_db;
drop database RecoveryMixedDb;
-- @session

drop account recovery_case_34634;
