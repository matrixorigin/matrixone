# issue #35450: ALTER SEQUENCE replaces the physical relation, not the
# session-local sequence history associated with its stable logical identity.
drop account if exists issue35450_acc;
drop database if exists issue35450;
drop database if exists issue35450_other;
create database issue35450;
use issue35450;

-- The original two sessions retain different CURRVAL/LASTVAL histories.
create sequence s as bigint increment by 1 start with 1;
select nextval('s');
-- @session:id=1
use issue35450;
select nextval('s');
select currval('s');
-- @session
select currval('s');
alter sequence s increment by 2;
select currval('s');
select lastval();
-- @session:id=1
select currval('s');
select lastval();
-- @session
select nextval('s');
-- @session:id=1
select nextval('s');

-- A fresh session has no history until its own NEXTVAL. Existing sessions
-- remain independent after that allocation.
-- @session:id=3
use issue35450;
select currval('s');
select lastval();
select nextval('s');
select currval('s');
select lastval();
-- @session
select currval('s');
select lastval();
-- @session:id=1
select currval('s');
select lastval();

-- Rejected ALTER does not replace the relation or disturb either history.
-- @session
create sequence s_reject as bigint increment by 1 start with 1;
select nextval('s_reject');
-- @session:id=1
select nextval('s_reject');
-- @session
alter sequence s_reject increment by 0;
select currval('s_reject');
-- @session:id=1
select currval('s_reject');
-- @session
select nextval('s_reject');
-- @session:id=1
select nextval('s_reject');

-- Rolling back ALTER restores its definition and preserves session history.
-- @session
create sequence s_rollback as bigint increment by 1 start with 1;
select nextval('s_rollback');
set autocommit=0;
alter sequence s_rollback increment by 2;
select currval('s_rollback');
rollback;
set autocommit=1;
select currval('s_rollback');
select lastval();
select nextval('s_rollback');
select currval('s_rollback');

-- Prepared NEXTVAL, CURRVAL and sequence-backed inserts continue without
-- replaying values after the physical replacement.
create sequence s_prepared as bigint increment by 1 start with 1;
create table t_prepared(id bigint primary key default nextval('s_prepared'), v int);
prepare next_prepared from 'select nextval(''s_prepared'')';
prepare curr_prepared from 'select currval(''s_prepared'')';
prepare insert_prepared from 'insert into t_prepared(v) values (10)';
execute next_prepared;
execute insert_prepared;
execute curr_prepared;
alter sequence s_prepared increment by 2;
execute next_prepared;
execute curr_prepared;
execute insert_prepared;
execute curr_prepared;
select id,v from t_prepared order by id;
deallocate prepare next_prepared;
deallocate prepare curr_prepared;
deallocate prepare insert_prepared;

-- Ordinary DROP/recreate is a new logical sequence. Neither the dropping
-- session nor another original session can read the old CURRVAL through the
-- replacement.
create sequence s_recreate as bigint increment by 1 start with 1;
select nextval('s_recreate');
-- @session:id=1
select nextval('s_recreate');
-- @session
drop sequence s_recreate;
create sequence s_recreate as bigint increment by 1 start with 100;
select currval('s_recreate');
-- @session:id=1
select currval('s_recreate');
-- @session
select nextval('s_recreate');
-- @session:id=1
select nextval('s_recreate');
select currval('s_recreate');
-- @session
select currval('s_recreate');

-- Same-named sequences in different databases have independent histories.
create sequence s_isolated as bigint increment by 1 start with 1;
select nextval('s_isolated');
create database issue35450_other;
use issue35450_other;
create sequence s_isolated as bigint increment by 1 start with 10;
select nextval('s_isolated');
use issue35450;
alter sequence s_isolated increment by 2;
select currval('s_isolated');
use issue35450_other;
select currval('s_isolated');
select nextval('s_isolated');
use issue35450;
select currval('s_isolated');
select nextval('s_isolated');

-- Type changes preserve the old value even when the next allocation crosses
-- the original type boundary. Exhaustion does not erase the current value.
create sequence s_type as smallint minvalue 1 maxvalue 32767 start with 32766 no cycle;
select nextval('s_type');
alter sequence s_type as bigint increment by 2 minvalue 1 maxvalue 40000;
select currval('s_type');
select lastval();
select nextval('s_type');
select currval('s_type');
alter sequence s_type maxvalue 32768;
select nextval('s_type');
select currval('s_type');
select lastval();

-- The same database and sequence names in another account are isolated.
create sequence s_account as bigint increment by 1 start with 1;
select nextval('s_account');
create account issue35450_acc admin_name='admin' identified by '111';
-- @session:id=2&user=issue35450_acc:admin&password=111
create database issue35450;
use issue35450;
create sequence s_account as bigint increment by 1 start with 5;
select nextval('s_account');
-- @session
alter sequence s_account increment by 2;
select currval('s_account');
-- @session:id=2&user=issue35450_acc:admin&password=111
use issue35450;
select currval('s_account');
select nextval('s_account');
-- @session
select nextval('s_account');

-- Tenant-owned objects are removed before dropping the tenant.
-- @session:id=2&user=issue35450_acc:admin&password=111
drop database issue35450;
-- @session
drop account issue35450_acc;
drop database issue35450_other;
drop database issue35450;
