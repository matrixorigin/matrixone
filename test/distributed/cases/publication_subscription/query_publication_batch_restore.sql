drop snapshot if exists qpr_batch_snap;
drop pitr if exists qpr_batch_pitr;
drop publication if exists qpr_batch_a_table;
drop publication if exists qpr_batch_b_implicit;
drop publication if exists qpr_batch_c_join;
drop database if exists qpr_batch_db;
drop account if exists qpr_batch_reader;
create account qpr_batch_reader admin_name 'admin' identified by '111';
create database qpr_batch_db;
create table qpr_batch_db.`order`(id int primary key);
create table qpr_batch_db.peer(id int primary key, label varchar(12));
insert into qpr_batch_db.`order` values (7);
insert into qpr_batch_db.peer values (7, 'original');
create publication qpr_batch_a_table database qpr_batch_db table peer account qpr_batch_reader;
create publication qpr_batch_b_implicit database qpr_batch_db query (select id + 1 from `order`) account qpr_batch_reader;
create publication qpr_batch_c_join database qpr_batch_db query (select p.*, o.id as `source id` from peer p join `order` o on p.id = o.id) account qpr_batch_reader;
create snapshot qpr_batch_snap for database qpr_batch_db;
update qpr_batch_db.peer set label = 'changed';
restore database qpr_batch_db {snapshot='qpr_batch_snap'};
-- @session:id=1&user=qpr_batch_reader:admin&password=111
drop database if exists qpr_table_sub;
drop database if exists qpr_implicit_sub;
drop database if exists qpr_join_sub;
create database qpr_table_sub from sys publication qpr_batch_a_table;
create database qpr_implicit_sub from sys publication qpr_batch_b_implicit;
create database qpr_join_sub from sys publication qpr_batch_c_join;
select id, label from qpr_table_sub.peer;
select cast(`id + 1` as signed) as advanced from qpr_implicit_sub.qpr_batch_b_implicit;
select id, label, `source id` from qpr_join_sub.qpr_batch_c_join;
-- @session
create pitr qpr_batch_pitr for database qpr_batch_db range 1 'h';
-- @sleep:1
-- @capture:qpr_batch_point
select date_format(current_timestamp(6), '%Y-%m-%d %H:%i:%s');
-- @sleep:1
update qpr_batch_db.peer set label = 'after pitr';
restore database qpr_batch_db from pitr qpr_batch_pitr '{{qpr_batch_point}}';
-- @session:id=1&user=qpr_batch_reader:admin&password=111
select id, label from qpr_table_sub.peer;
select cast(`id + 1` as signed) as advanced from qpr_implicit_sub.qpr_batch_b_implicit;
select id, label, `source id` from qpr_join_sub.qpr_batch_c_join;
drop database qpr_table_sub;
drop database qpr_implicit_sub;
drop database qpr_join_sub;
-- @session
drop snapshot qpr_batch_snap;
drop pitr qpr_batch_pitr;
drop publication qpr_batch_a_table;
drop publication qpr_batch_b_implicit;
drop publication qpr_batch_c_join;
drop database qpr_batch_db;
drop account qpr_batch_reader;
