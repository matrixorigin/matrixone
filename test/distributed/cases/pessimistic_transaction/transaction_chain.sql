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
drop database txn_chain;
