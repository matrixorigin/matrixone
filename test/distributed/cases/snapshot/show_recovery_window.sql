drop database if exists db1;
drop database if exists db2;
drop database if exists db3;
drop account if exists acc1;

create account acc1 admin_name "root1" identified by "111";

-- @session:id=1&user=acc1:root1&password=111
drop database if exists test1;
create database test1;
create database test2;
create table test1.t1 (a int);
create table test2.t1 (a int);

drop snapshot if exists acc_sp0;
drop snapshot if exists acc_sp1;
drop snapshot if exists acc_sp2;
drop pitr if exists acc_pitr0;
drop pitr if exists acc_pitr1;

create snapshot acc_sp0 for account acc1;
create snapshot acc_sp1 for database test1;
create snapshot acc_sp2 for table test1 t1;
create pitr acc_pitr0 for database test1 range 2 'h';
create pitr acc_pitr1 for table test1 t1 range 3 'h';

-- @ignore:4
show recovery_window for account acc1;
-- @ignore:4
show recovery_window for database test1;
-- @ignore:4
show recovery_window for table test2 t1;

drop table test1.t1;
-- @ignore:4
show recovery_window for table test1 t1;

drop database test1;
-- @ignore:4
show recovery_window for database test1;
-- @ignore:4
show recovery_window for account acc1;

drop snapshot acc_sp0;
drop snapshot acc_sp1;
drop pitr acc_pitr0;

-- @ignore:4
show recovery_window for table test1 t1;

drop snapshot acc_sp2;
drop pitr acc_pitr1;

show recovery_window for table test1 t1;
-- @session

create database db1;
create table db1.t1 (a int);

create database db2;
create table db2.t1 (a int);

drop snapshot if exists sys_sp0;
drop snapshot if exists sys_sp1;
drop snapshot if exists sys_sp2;
drop snapshot if exists sys_sp3;
drop snapshot if exists sys_sp4;
drop snapshot if exists sys_sp5;

drop pitr if exists sys_pitr0;
drop pitr if exists sys_pitr1;
drop pitr if exists sys_pitr2;
drop pitr if exists sys_pitr3;
drop pitr if exists sys_pitr4;
drop pitr if exists sys_pitr5;

create snapshot sys_sp0 for account acc1;
create snapshot sys_sp1 for account sys;
create snapshot sys_sp2 for database db1;
create snapshot sys_sp3 for database db2;
create snapshot sys_sp4 for table db1 t1;
create snapshot sys_sp5 for table db2 t1;
create pitr sys_pitr0 for account acc1 range 1 'h';
create pitr sys_pitr1 for account sys  range 1 'h';
create pitr sys_pitr2 for database db1 range 1 'h';
create pitr sys_pitr3 for database db2 range 1 'h';
create pitr sys_pitr4 for table db1 t1 range 1 'h';
create pitr sys_pitr5 for table db2 t1 range 1 'h';

-- @ignore:4
show recovery_window for account sys;
-- @ignore:4
show recovery_window for account acc1;
-- @ignore:4
show recovery_window for table db1 t1;
-- @ignore:4
show recovery_window for table db2 t1;

drop account acc1;
-- @ignore:4
show recovery_window for account acc1;

drop database db1;
-- @ignore:4
show recovery_window for table db1 t1;

drop database db2;
-- @ignore:4
show recovery_window for table db2 t1;

drop snapshot sys_sp0;
drop snapshot sys_sp1;
drop snapshot sys_sp2;
drop snapshot sys_sp3;
drop snapshot sys_sp4;
drop pitr sys_pitr0;
drop pitr sys_pitr1;
drop pitr sys_pitr2;
drop pitr sys_pitr3;
drop pitr sys_pitr4;

-- @ignore:4
show recovery_window for table db1 t1;
-- @ignore:4
show recovery_window for table db2 t1;

drop snapshot sys_sp5;
drop pitr sys_pitr5;

-- @ignore:4
show recovery_window for table db2 t1;

create database db3;
use db3;

create table t1(a int);
create snapshot sp0 for table db3 t1;
create pitr pitr0 for table db3 t1 range 1 'h';

drop table t1;
create table t1(a int);
create snapshot sp1 for table db3 t1;
create pitr pitr1 for table db3 t1 range 1 'h';

drop table t1;
create table t1(a int);
create snapshot sp2 for table db3 t1;
create pitr pitr2 for table db3 t1 range 1 'h';

-- @ignore:4
show recovery_window for table db3 t1;

drop database db3;
drop pitr pitr0;
drop pitr pitr1;
drop pitr pitr2;
drop snapshot sp0;
drop snapshot sp1;
drop snapshot sp2;

-- Dynamic interval bounds and matching RESTORE results are asserted by TestPitrRecoveryWindowMatchesRestore.
drop pitr if exists rw34635_db;
drop pitr if exists rw34635_account;
drop database if exists recovery_window_34635;
create database recovery_window_34635;
create pitr rw34635_db for database recovery_window_34635 range 1 'h';
create table recovery_window_34635.after_t (id int primary key);
insert into recovery_window_34635.after_t values (1);
-- @regex("account +¦ +sys +¦ +recovery_window_34635 +¦ +after_t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_db'[}].*",true)
show recovery_window for account sys;
-- @regex("database +¦ +sys +¦ +recovery_window_34635 +¦ +after_t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_db'[}].*",true)
show recovery_window for database recovery_window_34635;
-- @regex("table +¦ +sys +¦ +recovery_window_34635 +¦ +after_t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_db'[}].*",true)
show recovery_window for table recovery_window_34635 after_t;
drop pitr rw34635_db;
drop database recovery_window_34635;
create pitr rw34635_account for account range 1 'h';
create database recovery_window_34635;
create table recovery_window_34635.t (id int primary key);
insert into recovery_window_34635.t values (11);
drop database recovery_window_34635;
create database recovery_window_34635;
create table recovery_window_34635.t (id int primary key);
insert into recovery_window_34635.t values (22);
-- @regex("account +¦ +sys +¦ +recovery_window_34635 +¦ +t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_account'[}], [{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_account'[}].*",true)
show recovery_window for account sys;
-- @regex("database +¦ +sys +¦ +recovery_window_34635 +¦ +t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_account'[}], [{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_account'[}].*",true)
show recovery_window for database recovery_window_34635;
-- @regex("table +¦ +sys +¦ +recovery_window_34635 +¦ +t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_account'[}], [{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_account'[}].*",true)
show recovery_window for table recovery_window_34635 t;
drop pitr rw34635_account;
drop database recovery_window_34635;

drop pitr if exists rw34635_table;
drop database if exists recovery_window_34635;
create database recovery_window_34635;
create table recovery_window_34635.t (id int primary key);
create pitr rw34635_table for table recovery_window_34635 t range 1 'h';
insert into recovery_window_34635.t values (11);
rename table recovery_window_34635.t to recovery_window_34635.u;
-- @regex("account +¦ +sys +¦ +recovery_window_34635 +¦ +t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_table'[}].*",true)
show recovery_window for account sys;
-- @regex("database +¦ +sys +¦ +recovery_window_34635 +¦ +t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_table'[}].*",true)
show recovery_window for database recovery_window_34635;
-- @regex("table +¦ +sys +¦ +recovery_window_34635 +¦ +t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34635_table'[}].*",true)
show recovery_window for table recovery_window_34635 t;
show recovery_window for table recovery_window_34635 u;
drop pitr rw34635_table;
drop database recovery_window_34635;

drop pitr if exists rw34772_replay;
drop pitr if exists rw34772_seed;
drop database if exists rw34772_objects;
create database rw34772_objects;
create pitr rw34772_replay for database rw34772_objects range 1 'h';
create table rw34772_objects.indexed_t (id int primary key, v int, key idx_v (v));
create table rw34772_objects.partitioned_t (id int primary key) partition by range columns (id) (partition p0 values less than (10), partition p1 values less than (20));
create temporary table rw34772_objects.temp_t (id int primary key);
select relkind, count(*) from mo_catalog.mo_tables where reldatabase = 'rw34772_objects' group by relkind order by relkind;
-- @regex("database +¦ +sys +¦ +rw34772_objects +¦ ++(?!indexed_t +¦|partitioned_t +¦)",false)
-- @regex("database +¦ +sys +¦ +rw34772_objects +¦ +indexed_t +¦ +.*'source':'pitr', 'source_name':'rw34772_replay'",true)
-- @regex("database +¦ +sys +¦ +rw34772_objects +¦ +partitioned_t +¦ +.*'source':'pitr', 'source_name':'rw34772_replay'",true)
show recovery_window for database rw34772_objects;
drop pitr rw34772_replay;
create pitr rw34772_seed for database rw34772_objects range 1 'h';
-- @regex("database +¦ +sys +¦ +rw34772_objects +¦ ++(?!indexed_t +¦|partitioned_t +¦)",false)
-- @regex("database +¦ +sys +¦ +rw34772_objects +¦ +indexed_t +¦ +.*'source':'pitr', 'source_name':'rw34772_seed'",true)
-- @regex("database +¦ +sys +¦ +rw34772_objects +¦ +partitioned_t +¦ +.*'source':'pitr', 'source_name':'rw34772_seed'",true)
show recovery_window for database rw34772_objects;
drop pitr rw34772_seed;
drop temporary table rw34772_objects.temp_t;
drop database rw34772_objects;

drop pitr if exists rw34772_cross_pitr;
drop account if exists rw34772_cross;
drop database if exists rw34772_sys_only;
create database rw34772_sys_only;
create table rw34772_sys_only.marker_t (id int);
create account rw34772_cross admin_name 'admin' identified by '111';
-- @session:id=3&user=rw34772_cross:admin&password=111
drop database if exists rw34772_target;
create database rw34772_target;
drop table if exists rw34772_target.before_t;
create table rw34772_target.before_t (id int);
-- @session
create pitr rw34772_cross_pitr for account rw34772_cross range 1 'h' internal;
-- @session:id=4&user=rw34772_cross:admin&password=111
drop table if exists rw34772_target.after_t;
create table rw34772_target.after_t (id int);
-- @regex("account +¦ +rw34772_cross +¦ ++(?!rw34772_target +¦)",false)
-- @regex("account +¦ +rw34772_cross +¦ +rw34772_target +¦ +after_t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34772_cross_pitr'[}].*",true)
-- @regex("account +¦ +rw34772_cross +¦ +rw34772_target +¦ +before_t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34772_cross_pitr'[}].*",true)
show recovery_window for account;
-- @session
-- @regex("account +¦ +rw34772_cross +¦ ++(?!rw34772_target +¦)",false)
-- @regex("account +¦ +rw34772_cross +¦ +rw34772_target +¦ +after_t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34772_cross_pitr'[}].*",true)
-- @regex("account +¦ +rw34772_cross +¦ +rw34772_target +¦ +before_t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34772_cross_pitr'[}].*",true)
show recovery_window for account rw34772_cross;
drop account rw34772_cross;
create account rw34772_cross admin_name 'admin' identified by '111';
-- @session:id=5&user=rw34772_cross:admin&password=111
drop database if exists rw34772_target;
create database rw34772_target;
drop table if exists rw34772_target.before_t;
create table rw34772_target.before_t (id int);
show recovery_window for account;
-- @session
-- @regex("account +¦ +rw34772_cross +¦ ++(?!rw34772_target +¦)",false)
-- @regex("account +¦ +rw34772_cross +¦ +rw34772_target +¦ +after_t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34772_cross_pitr'[}].*",true)
-- @regex("account +¦ +rw34772_cross +¦ +rw34772_target +¦ +before_t +¦ +.*[{]'start_time':'[0-9-]+ [0-9:.]+', 'end_time':'[0-9-]+ [0-9:.]+', 'source':'pitr', 'source_name':'rw34772_cross_pitr'[}].*",true)
show recovery_window for account rw34772_cross;
-- @session:id=6&user=rw34772_cross:admin&password=111
drop table if exists rw34772_target.after_t;
drop table rw34772_target.before_t;
drop database rw34772_target;
-- @session
drop pitr rw34772_cross_pitr;
drop account rw34772_cross;
drop database rw34772_sys_only;
