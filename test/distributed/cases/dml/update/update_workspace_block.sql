-- #36221. A single ordered update can produce a workspace batch spanning
-- two blocks. A wrong pre-commit scan also affects INSERT SELECT.
drop database if exists update_workspace_block;
create database update_workspace_block;
use update_workspace_block;
create table t(id int primary key, k int unique, v int not null);
create table audit_rows(id int, k int, v int);
insert into t select result,result,0 from generate_series(1,8193) g;
begin;
update t set v=v+1 order by id desc limit 8193;
select count(*),count(distinct id),min(id),max(id),sum(id),sum(v) from t;
insert into audit_rows select * from t;
commit;
select count(*),count(distinct id),min(id),max(id),sum(id),sum(v) from audit_rows;
drop database update_workspace_block;
