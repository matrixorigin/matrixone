-- A current operand with pending writes cannot be compared against committed
-- change history. Reject explicitly, preserve prior DML, keep pinned history.
drop database if exists branch_dirty_workspace;
create database branch_dirty_workspace;
use branch_dirty_workspace;
create table p (id int primary key, v int);
insert into p values (1,10),(2,20);
data branch create table b from p;
create table unrelated (id int primary key, v int);
insert into unrelated values (1,0);
create snapshot db_dirty_b for table branch_dirty_workspace b;
create snapshot db_dirty_p for table branch_dirty_workspace p;

begin;
update b set v=99 where id=1;
select * from b order by id;
data branch diff b against p output count;
data branch diff p against b output count;
data branch merge b into p when conflict accept;
-- Explicitly pinned operands are not current operands.
data branch diff b{snapshot="db_dirty_b"} against p output count;
data branch diff b{snapshot="db_dirty_b"} against p{snapshot="db_dirty_p"} output count;
select * from b order by id;
select * from p order by id;
commit;
data branch diff b against p output count;

set autocommit=0;
begin;
update p set v=777 where id=2;
data branch diff b against p output count;
data branch merge b into p when conflict accept;
select * from p order by id;
rollback;
set autocommit=1;
select * from p order by id;

-- The transaction may have writes to a different physical table.
begin;
update unrelated set v=1 where id=1;
data branch merge b into p when conflict accept;
commit;
select * from p order by id;
select * from unrelated;
data branch diff b against p output count;

-- Current logical operands include all physical members used by the collector.
create table part_p (id int primary key, v int) partition by range columns(id) (partition p0 values less than (10), partition p1 values less than (MAXVALUE));
insert into part_p values (1,10),(11,110);
data branch create table part_b from part_p;
create table part_unrelated (id int primary key, v int) partition by range columns(id) (partition p0 values less than (10), partition p1 values less than (MAXVALUE));
insert into part_unrelated values (1,0),(11,0);
create snapshot db_dirty_part_b for table branch_dirty_workspace part_b;
begin;
update part_b set v=999 where id=11;
data branch diff part_b against part_p output count;
data branch merge part_b into part_p when conflict accept;
data branch diff part_b{snapshot="db_dirty_part_b"} against part_p output count;
select * from part_b order by id;
select * from part_p order by id;
rollback;
begin;
insert into part_p values (2,20);
data branch diff part_b against part_p output count;
data branch merge part_b into part_p when conflict accept;
select * from part_p order by id;
rollback;
update part_b set v=120 where id=11;
begin;
update part_unrelated set v=5 where id=11;
data branch merge part_b into part_p when conflict accept;
commit;
select * from part_p order by id;
select * from part_unrelated order by id;
-- Before publication, a partitioned operand is stored as a raw transaction-local relation.
begin;
create table part_local_src (id int primary key, v int) partition by range columns(id) (partition p0 values less than (10), partition p1 values less than (MAXVALUE));
insert into part_local_src values (3,30),(13,130);
data branch diff part_local_src against part_p output count;
data branch merge part_local_src into part_p when conflict skip;
rollback;
show tables like 'part_local_src';
select * from part_p order by id;
begin;
create table part_local_dst (id int primary key, v int) partition by range columns(id) (partition p0 values less than (10), partition p1 values less than (MAXVALUE));
insert into part_local_dst values (4,40),(14,140);
data branch diff part_p against part_local_dst output count;
data branch merge part_p into part_local_dst when conflict skip;
rollback;
show tables like 'part_local_dst';
select * from part_p order by id;

drop snapshot db_dirty_part_b;

drop snapshot db_dirty_b;
drop snapshot db_dirty_p;
drop database branch_dirty_workspace;
