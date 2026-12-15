drop pitr if exists pitr_34670_tick;
drop pitr if exists pitr_34669_quote;
drop snapshot if exists snapshot_34669_quote;
drop database if exists restore_quoted_table;
create database restore_quoted_table;
use restore_quoted_table;

create table `t``tick` (id int primary key, v varchar(16));
insert into restore_quoted_table.`t``tick` values (1, 'before');
create pitr pitr_34670_tick for table restore_quoted_table `t``tick` range 1 'h';
select relname from mo_catalog.mo_tables where reldatabase = 'restore_quoted_table' and relname = 't`tick';
select table_name from mo_catalog.mo_pitr where pitr_name = 'pitr_34670_tick';

-- Use two apostrophes because mo-tester counts quotes while splitting statements.
create table `t'quoted'name` (id int primary key, v varchar(16));
insert into restore_quoted_table.`t'quoted'name` values (1, 'before');
create snapshot snapshot_34669_quote for table restore_quoted_table `t'quoted'name`;
create pitr pitr_34669_quote for table restore_quoted_table `t'quoted'name` range 1 'h';
select table_name from mo_catalog.mo_snapshots where sname = 'snapshot_34669_quote';
select table_name from mo_catalog.mo_pitr where pitr_name = 'pitr_34669_quote';

update restore_quoted_table.`t'quoted'name` set v = 'after' where id = 1;
select id, v from restore_quoted_table.`t'quoted'name`;
restore table restore_quoted_table.`t'quoted'name`{snapshot='snapshot_34669_quote'};
select id, v from restore_quoted_table.`t'quoted'name`;

drop pitr pitr_34670_tick;
drop pitr pitr_34669_quote;
drop snapshot snapshot_34669_quote;
drop database restore_quoted_table;
