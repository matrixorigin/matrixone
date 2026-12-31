-- #33221. With autocommit enabled the next write needs a new transaction.
drop database if exists txn_chain;
create database txn_chain;
use txn_chain;
create table t (id int primary key);

start transaction;
insert into t values (1);
commit and chain;
insert into t values (2);
-- Only the first transaction is visible to a second session.
-- @session:id=1{
use txn_chain;
select id from t order by id;
-- @session}
rollback;
select id from t order by id;

start transaction;
insert into t values (3);
rollback and chain;
insert into t values (4);
rollback;
select id from t order by id;

-- A successor inherits the active access mode, even across repeated chains.
start transaction read only;
commit and chain no release;
insert into t values (5);
rollback and chain;
insert into t values (6);
commit and no chain;

-- NO CHAIN restores normal autocommit behavior.
insert into t values (7);
rollback;
select id from t order by id;

-- A plain completion starts the next transaction when CHAIN is the default.
set session completion_type = 'CHAIN';
begin;
insert into t values (8);
commit;
insert into t values (9);
rollback;
insert into t values (10);
-- @session:id=1{
use txn_chain;
select id from t where id >= 8 order by id;
-- @session}
rollback and no chain;

-- Explicit NO CHAIN overrides the default for just this completion.
insert into t values (11);
rollback work and no chain;
select id from t where id >= 8 order by id;

-- WORK is optional and NO RELEASE does not cancel an explicit chain.
set session completion_type = 'RELEASE';
begin;
commit work and chain no release;
insert into t values (12);
rollback work no release;
set session completion_type = 'NO_CHAIN';
select id from t where id >= 8 order by id;
drop database txn_chain;
