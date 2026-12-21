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
rollback;
set autocommit = 1;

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

drop database issue34973_seq_rename;
