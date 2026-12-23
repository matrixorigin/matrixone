drop database if exists alter_check_regression;
create database alter_check_regression;
use alter_check_regression;
create table stock (id int primary key, qty int, cap int, constraint qty_ok check (qty >= 0), constraint cap_ok check (cap <= 10));
insert into stock values (1, 4, 5), (2, null, null);
select constraint_name, enforced from information_schema.table_constraints where table_schema = 'alter_check_regression' and table_name = 'stock' and constraint_type = 'CHECK' order by constraint_name;
insert into stock values (3, -1, 5);
-- Disable just one named check. Other checks and NULL semantics remain intact.
alter table stock alter check QTY_OK not enforced;
insert into stock values (3, -1, 5);
update stock set qty = -2 where id = 1;
insert into stock values (4, 1, 20);
alter table stock alter check missing_check enforced;
select constraint_name, enforced from information_schema.table_constraints where table_schema = 'alter_check_regression' and table_name = 'stock' and constraint_type = 'CHECK' order by constraint_name;
create table stock_copy like stock;
insert into stock_copy values (1, -2, 4);
select qty from stock_copy;
-- A failed validation must keep both the original data and the disabled state.
alter table stock alter check qty_ok enforced;
select constraint_name, enforced from information_schema.table_constraints where table_schema = 'alter_check_regression' and table_name = 'stock' and constraint_type = 'CHECK' order by constraint_name;
select id, qty from stock order by id;
update stock set qty = abs(qty);
alter table stock alter constraint qty_ok enforced;
select constraint_name, enforced from information_schema.table_constraints where table_schema = 'alter_check_regression' and table_name = 'stock' and constraint_type = 'CHECK' order by constraint_name;
update stock set qty = -1 where id = 1;
insert into stock values (4, -1, 1);
select id, qty from stock order by id;
-- COPY must carry RENAME TO and COMMENT through the replacement.
create table rename_ok (id int primary key, a int, constraint c check (a > 0) not enforced);
insert into rename_ok values (1, 1);
alter table rename_ok alter check c enforced, rename to rename_ok_t2, comment = 'copied';
select table_name, table_comment from information_schema.tables where table_schema = 'alter_check_regression' and table_name = 'rename_ok_t2';
select constraint_name, enforced from information_schema.table_constraints where table_schema = 'alter_check_regression' and table_name = 'rename_ok_t2' and constraint_type = 'CHECK' order by constraint_name;
-- Failed COPY validation must leave the source name and disabled state intact.
create table rename_fail (id int primary key, a int, constraint c check (a > 0) not enforced);
insert into rename_fail values (1, -1);
alter table rename_fail alter check c enforced, rename to rename_fail_t2;
select table_name, enforced from information_schema.table_constraints where table_schema = 'alter_check_regression' and table_name in ('rename_fail', 'rename_fail_t2') and constraint_type = 'CHECK' order by table_name;
select id, a from rename_fail;
drop table rename_ok_t2;
drop table rename_fail;
create table serial_stock(id int auto_increment primary key, qty int, constraint c check (qty > 0));
insert into serial_stock(qty) values (1);
alter table serial_stock alter check c not enforced, algorithm=inplace;
insert into serial_stock(qty) values (-1);
select id, qty from serial_stock order by id;
create table inline_stock(id int primary key, qty int check(qty > 0) not enforced);
insert into inline_stock values (1, -1);
select qty from inline_stock;
-- Partitioned COPY must rename its physical partitions and catalog metadata too.
create table partition_copy (id int, a int, constraint c check (a > 0) not enforced) partition by hash(id) partitions 2;
insert into partition_copy values (1, 1), (2, 1);
alter table partition_copy alter check c enforced, rename to partition_copy_t2;
select m.table_name AS table_name, p.partition_table_name AS partition_table_name
from mo_catalog.mo_partition_metadata m join mo_catalog.mo_partition_tables p on m.table_id = p.primary_table_id
where m.database_name = 'alter_check_regression' order by m.table_name, p.partition_table_name;
select table_name, partition_name from information_schema.partitions
where table_schema = 'alter_check_regression' and table_name = 'partition_copy_t2' order by partition_name;
show create table partition_copy_t2;
insert into partition_copy_t2 values (3, -1);
insert into partition_copy_t2 values (3, 1);
alter table partition_copy_t2 add column b int;
select m.table_name AS table_name, p.partition_table_name AS partition_table_name
from mo_catalog.mo_partition_metadata m join mo_catalog.mo_partition_tables p on m.table_id = p.primary_table_id
where m.database_name = 'alter_check_regression' order by m.table_name, p.partition_table_name;
show create table partition_copy_t2;
drop table partition_copy_t2;

-- A failed partitioned COPY must leave the source and its partitions untouched.
create table partition_copy_fail (id int, a int, constraint c check (a > 0) not enforced) partition by hash(id) partitions 2;
insert into partition_copy_fail values (1, -1);
alter table partition_copy_fail alter check c enforced, rename to partition_copy_fail_t2;
select m.table_name AS table_name, p.partition_table_name AS partition_table_name
from mo_catalog.mo_partition_metadata m join mo_catalog.mo_partition_tables p on m.table_id = p.primary_table_id
where m.database_name = 'alter_check_regression' order by m.table_name, p.partition_table_name;
select table_name, partition_name from information_schema.partitions
where table_schema = 'alter_check_regression' and table_name in ('partition_copy_fail', 'partition_copy_fail_t2') order by table_name, partition_name;
select table_name, enforced from information_schema.table_constraints
where table_schema = 'alter_check_regression' and table_name in ('partition_copy_fail', 'partition_copy_fail_t2') and constraint_type = 'CHECK';
insert into partition_copy_fail values (2, -1);

-- COPY companion retains AUTO_INCREMENT; the embedded regression checks the comment limit.
create table copy_option_boundaries (id int auto_increment primary key, a int, constraint c check (a > 0) not enforced);
alter table copy_option_boundaries alter check c enforced, auto_increment = 20000;
insert into copy_option_boundaries (a) values (1);
select id, a from copy_option_boundaries;
insert into copy_option_boundaries (a) values (-1);
show create table copy_option_boundaries;

create table tiny_signed (id tinyint auto_increment primary key, a int, constraint c check (a > 0));
alter table tiny_signed alter check c not enforced;
alter table tiny_signed alter check c enforced;
alter table tiny_signed alter check c enforced;
insert into tiny_signed (a) values (1);
select tiny_signed.id, tc.enforced from tiny_signed join information_schema.table_constraints tc
on tc.table_schema = 'alter_check_regression' and tc.table_name = 'tiny_signed' and tc.constraint_name = 'c';

create table tiny_unsigned (id tinyint unsigned auto_increment primary key, a int, constraint c check (a > 0) not enforced);
alter table tiny_unsigned alter check c enforced;
alter table tiny_unsigned alter check c enforced;
insert into tiny_unsigned (a) values (1);
select tiny_unsigned.id, tc.enforced from tiny_unsigned join information_schema.table_constraints tc
on tc.table_schema = 'alter_check_regression' and tc.table_name = 'tiny_unsigned' and tc.constraint_name = 'c';

create table tiny_bad (id tinyint auto_increment primary key, a int, constraint c check (a > 0) not enforced);
insert into tiny_bad (a) values (-1);
alter table tiny_bad alter check c enforced;
select enforced from information_schema.table_constraints
where table_schema = 'alter_check_regression' and table_name = 'tiny_bad' and constraint_name = 'c';
create table compound_check (id int primary key, qty int, cap int, constraint qty_ok check (qty >= 0) not enforced, constraint cap_ok check (cap <= 10));
insert into compound_check values (1, -1, 5);
alter table compound_check alter check qty_ok enforced, alter check cap_ok not enforced;
insert into compound_check values (2, 1, 20);
update compound_check set qty = 1;
alter table compound_check alter check qty_ok enforced, alter check cap_ok not enforced;
select constraint_name, enforced from information_schema.table_constraints where table_schema = 'alter_check_regression' and table_name = 'compound_check' and constraint_type = 'CHECK' order by constraint_name;
insert into compound_check values (2, -1, 5);
insert into compound_check values (2, 1, 20);
delete from compound_check where id = 2;
alter table compound_check alter check cap_ok enforced, alter check qty_ok not enforced;
select constraint_name, enforced from information_schema.table_constraints where table_schema = 'alter_check_regression' and table_name = 'compound_check' and constraint_type = 'CHECK' order by constraint_name;
insert into compound_check values (2, -1, 5);
insert into compound_check values (3, 1, 20);
create table tiny_copy (id tinyint auto_increment primary key, a int, constraint c check (a > 0) not enforced);
alter table tiny_copy alter check c enforced, auto_increment = 20;
insert into tiny_copy (a) values (1);
select id, a from tiny_copy;
insert into tiny_copy (a) values (-1);
drop database alter_check_regression;
