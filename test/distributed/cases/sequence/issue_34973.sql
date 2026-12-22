-- #34973: ALTER TABLE ... RENAME TO must not roll back a consumed sequence value.
drop database if exists issue34973_seq_rename;
create database issue34973_seq_rename;
use issue34973_seq_rename;
create sequence rn as bigint increment by 1 start with 1 no cycle;

select nextval('rn');

create sequence rn_first as bigint increment by 1 start with 1 no cycle;
set autocommit = 0;
-- The first statement with autocommit disabled must use the same admission rule.
-- @regex("^not supported: ALTER TABLE RENAME in an active transaction$", true)
alter table rn_first rename to rn_first_new;
select nextval('rn_first');
-- Repeat after rollback and verify that neither issued value is reused.
rollback;
-- @regex("^not supported: ALTER TABLE RENAME in an active transaction$", true)
alter table rn_first rename to rn_first_new;
select nextval('rn_first');
rollback;
set autocommit = 1;

select nextval('rn_first');
create sequence implicit_seq;
set autocommit = 0;
rename table implicit_seq to implicit_new;
rollback;
set autocommit = 1;
select nextval('implicit_new');
create temporary table rn_first (id int);
set autocommit = 0;
alter table rn_first rename to shadow_new;
rollback;
set autocommit = 1;
drop temporary table rn_first;

-- Prepared statements must use the database captured at PREPARE time, not the
-- database active when EXECUTE starts.
drop database if exists issue34973_prepare_a;
drop database if exists issue34973_prepare_b;
create database issue34973_prepare_a;
create database issue34973_prepare_b;
use issue34973_prepare_a;
create sequence prepared_name as bigint increment by 1 start with 1 no cycle;
prepare prepared_sequence_rename from 'alter table prepared_name rename to prepared_name_new';
use issue34973_prepare_b;
create table prepared_name (id int);
set autocommit = 0;
-- @regex("^not supported: ALTER TABLE RENAME in an active transaction$", true)
execute prepared_sequence_rename;
rollback;
set autocommit = 1;
deallocate prepare prepared_sequence_rename;
use issue34973_prepare_a;
select nextval('prepared_name');

use issue34973_prepare_a;
create table prepared_ordinary (id int);
prepare prepared_ordinary_rename from 'alter table prepared_ordinary rename to prepared_ordinary_new';
use issue34973_prepare_b;
create sequence prepared_ordinary as bigint increment by 1 start with 1 no cycle;
set autocommit = 0;
execute prepared_ordinary_rename;
commit;
set autocommit = 1;
deallocate prepare prepared_ordinary_rename;
use issue34973_prepare_a;
select * from prepared_ordinary_new;
drop table prepared_ordinary_new;
use issue34973_prepare_b;
prepare qualified_rename from 'alter table issue34973_prepare_a.prepared_name rename to qualified_new';
begin;
execute qualified_rename;
rollback;
deallocate prepare qualified_rename;
begin;
execute missing_stmt;
rollback;
use issue34973_prepare_a;
create sequence mapped_seq;
create table issue34973_prepare_b.mapped_seq (id int);
create sequence issue34973_prepare_b.mapped_table;
create table mapped_table (id int);
create procedure run_ok() 'begin execute call_ok; end';
create procedure run_bad() 'begin execute call_bad; end';
create procedure outer_bad() 'begin call run_bad(); end';
create procedure inner_direct() 'begin alter table issue34973_prepare_a.mapped_seq rename to direct_bad; end';
create procedure outer_direct() 'begin call inner_direct(); end';
set enable_remap_hint = 1;
set remap_rewrites = '{"remapdb":{"issue34973_prepare_a":"issue34973_prepare_b"}}';
prepare mapped_ok from 'alter table mapped_seq rename to mapped_new';
prepare mapped_reject from 'alter table mapped_table rename to mapped_bad';
begin;
execute mapped_ok;
commit;
select * from issue34973_prepare_b.mapped_new;
begin;
execute mapped_reject;
rollback;
deallocate prepare mapped_ok;
deallocate prepare mapped_reject;
alter table issue34973_prepare_b.mapped_new rename to mapped_seq;
prepare call_ok from 'alter table mapped_seq rename to mapped_call';
prepare call_bad from 'alter table mapped_table rename to mapped_call_bad';
call outer_bad();
call run_bad();
create table issue34973_prepare_b.force_reprepare (id int);
call run_ok();
select * from issue34973_prepare_b.mapped_call;
deallocate prepare call_ok;
deallocate prepare call_bad;
set remap_rewrites = '';
set enable_remap_hint = 0;
create procedure local_prepare() 'begin prepare local_rename from "alter table issue34973_prepare_a.mapped_seq rename to local_bad"; execute local_rename; end';
call local_prepare();
deallocate prepare local_rename;
call outer_direct();
begin;
call outer_direct();
rollback;
select nextval('mapped_seq');
drop database issue34973_prepare_a;
drop database issue34973_prepare_b;
use issue34973_seq_rename;

begin;
-- Keep sequence allocation semantics consistent with ALTER SEQUENCE.
-- @regex("^not supported: ALTER TABLE RENAME in an active transaction$", true)
alter table rn rename to rn2;
rollback;
select nextval('rn');

alter table rn rename to rn2;
select nextval('rn2');

-- Ordinary table renames remain valid in an active transaction.
drop table if exists rename_table_in_txn;
drop table if exists rename_table_in_txn_new;
create table rename_table_in_txn (id int);
insert into rename_table_in_txn values (1);
begin;
alter table rename_table_in_txn rename to rename_table_in_txn_new;
commit;
select * from rename_table_in_txn_new;
drop table rename_table_in_txn_new;

-- Temporary table renames remain transaction-local and roll back with the transaction.
create temporary table temp_rename_in_txn (id int);
insert into temp_rename_in_txn values (2);
begin;
alter table temp_rename_in_txn rename to temp_rename_in_txn_new;
rollback;
select * from temp_rename_in_txn;
drop temporary table temp_rename_in_txn;

-- A combined rename ALTER keeps the existing ordinary-table behavior.
drop table if exists combined_rename_in_txn;
drop table if exists combined_rename_in_txn_new;
create table combined_rename_in_txn (id int, value int);
begin;
alter table combined_rename_in_txn rename to combined_rename_in_txn_new, rename column id to marker;
commit;
select marker from combined_rename_in_txn_new;
drop table combined_rename_in_txn_new;

create table prior_write (id int);
create sequence swap_name;
begin;
insert into prior_write values (1);
-- @session:id=1
use issue34973_seq_rename;
drop sequence swap_name;
create table swap_name (id int);
-- @session
alter table swap_name rename to swapped;
commit;
select * from swapped;
prepare swap_rename from 'alter table swapped rename to swapped_again';
begin;
insert into prior_write values (2);
-- @session:id=2
use issue34973_seq_rename;
drop table swapped;
create sequence swapped;
-- @session
execute swap_rename;
commit;
select * from prior_write order by id;
deallocate prepare swap_rename;
drop database issue34973_seq_rename;
