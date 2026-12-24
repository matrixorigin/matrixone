-- separate execution
select @@sql_select_limit;
set sql_select_limit=default;
select @@sql_select_limit;

-- set sql_select_limit after autocommit
set autocommit=0;
begin;
select @@sql_select_limit;
set sql_select_limit=default;
commit;
select @@sql_select_limit;

-- set sql_mode after autocommit
begin;
select @@sql_mode;
set sql_mode = 'NO_UNSIGNED_SUBTRACTION';
select @@sql_mode;
commit;
set @@sql_mode=default;


set autocommit=1;

-- Ordinary SET preserves the transaction and applies the session setting.
drop database if exists set_preserves_transaction;
create database set_preserves_transaction;
use set_preserves_transaction;
create table t (id int primary key);
set @saved_group_concat_max_len = @@session.group_concat_max_len;

begin;
insert into t values (1);
set session group_concat_max_len = 8192;
set session group_concat_max_len = 'invalid';
select @@session.group_concat_max_len;
select id from t;
-- @session:id=1{
select count(*) as visible_rows from set_preserves_transaction.t;
-- @session}
rollback;
select count(*) as visible_rows from t;
select @@session.group_concat_max_len;
set session group_concat_max_len = @saved_group_concat_max_len;

-- A prepared SET also preserves a transaction started with autocommit off.
set @set_txn_arg = 41;
prepare set_txn_stmt from 'set @set_txn_result = ? + 1';
set autocommit=0;
insert into t values (2);
execute set_txn_stmt using @set_txn_arg;
select @set_txn_result;
rollback;
set autocommit=1;
select count(*) as visible_rows from t;
deallocate prepare set_txn_stmt;

-- Changing autocommit from off to on still commits pending writes.
set autocommit=0;
insert into t values (3);
set autocommit=1;
rollback;
select id from t;
drop database set_preserves_transaction;
