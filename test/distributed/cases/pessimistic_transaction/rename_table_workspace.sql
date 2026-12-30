drop database if exists rename_workspace;
create database rename_workspace;
use rename_workspace;

-- Commit a row update immediately after renaming its table.
create table t (k int);
insert into t values (10);
begin;
update t set k = 11;
alter table t rename to dst;
commit;

-- Read pending writes under the new name and transfer a conditional delete.
insert into dst values (20);
begin;
delete from dst where k = 20;
alter table dst rename to middle;
select k from middle order by k;
update middle set k = 12 where k = 11;
alter table middle rename to final_dst;
commit;

-- Rollback restores the committed data and name.
begin;
update final_dst set k = 13;
alter table final_dst rename to rolled_back;
rollback;

-- Dropping the renamed table also processes the earlier row delete.
create table discarded (k int);
insert into discarded values (30);
begin;
update discarded set k = 31;
alter table discarded rename to discarded_dst;
drop table discarded_dst;
commit;

-- Commit spills the original rows at the workspace threshold. The table
-- reusing the source name must receive only its own insert.
create table spill_src (id int primary key, k int);
begin;
insert into spill_src select result, result from generate_series(1,5000) as g;
alter table spill_src rename to spill_dst;
create table spill_src (id int primary key, k int);
insert into spill_src values (6000,-1);
commit;

-- @session:id=1{
use rename_workspace;
show tables;
select k from final_dst order by k;
select count(*) as rows_written, min(id) as first_id, max(id) as last_id,
       sum(k) as total, sum(case when id = k then 0 else 1 end) as mismatches
from spill_dst;
select id, k from spill_src order by id;
-- @session}

drop database rename_workspace;
