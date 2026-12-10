drop database if exists auto_increment_rename_bvt;
create database auto_increment_rename_bvt;
use auto_increment_rename_bvt;

create table ids (payload int, id bigint auto_increment primary key) auto_id_cache=1;
insert into ids(payload) values (10);

alter table ids rename column id to renamed_id, algorithm=inplace;
alter table ids rename column payload to id, algorithm=inplace;
-- @session:id=1{
use auto_increment_rename_bvt;
select internal_auto_increment(database(), 'ids') as next_id;
insert into ids(id) values (20);
-- @session}
select id, renamed_id from ids order by id;

begin;
alter table ids rename column renamed_id to rolled_back_id, algorithm=inplace;
rollback;
insert into ids(id) values (30);
select id, renamed_id from ids order by id;

alter table ids rename column renamed_id to reset_first, auto_increment=100, algorithm=inplace;
insert into ids(id) values (40);
alter table ids auto_increment=200, rename column reset_first to reset_last, algorithm=inplace;
insert into ids(id) values (50);
select id, reset_last from ids order by id;

-- Both statements must keep using the original allocator row within this table.
select col_name, col_index, offset
  from mo_catalog.mo_increment_columns
  where table_id = (select rel_id from mo_catalog.mo_tables
                    where reldatabase = database() and relname = 'ids');

-- COPY uses the old physical slot to get the watermark and the planner column
-- identity to follow the allocator across a new name and position.
create table copy_ids (payload int, id bigint auto_increment primary key) auto_id_cache=4;
insert into copy_ids(payload) values (10);
alter table copy_ids rename column id to inplace_id, algorithm=inplace;
set @reserved = (select offset from mo_catalog.mo_increment_columns
                 where table_id = (select rel_id from mo_catalog.mo_tables
                                   where reldatabase = database() and relname = 'copy_ids'));
alter table copy_ids change column inplace_id copy_id bigint auto_increment first, algorithm=copy;
insert into copy_ids(payload) values (20);
select copy_id > @reserved as above_old_reservation from copy_ids where payload = 20;

drop database auto_increment_rename_bvt;
