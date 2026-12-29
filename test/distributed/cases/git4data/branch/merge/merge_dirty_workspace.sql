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

drop snapshot db_dirty_b;
drop snapshot db_dirty_p;
drop database branch_dirty_workspace;
