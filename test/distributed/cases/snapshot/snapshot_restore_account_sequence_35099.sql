-- Issue #35099: account snapshots containing sequences restore with the
-- historical source tenant and an independent allocation state.
drop snapshot if exists seqso35099_a_sp;
drop snapshot if exists seqso35099_c_sp;
drop snapshot if exists seqso35099_db_sp;
drop account if exists seqso35099_a;
drop account if exists seqso35099_b;
drop account if exists seqso35099_c;
drop account if exists seqso35099_d;

create account seqso35099_a admin_name 'test_user' identified by '111';
create account seqso35099_b admin_name 'test_user' identified by '111';
create account seqso35099_c admin_name 'test_user' identified by '111';
create account seqso35099_d admin_name 'test_user' identified by '111';

-- The source account has called, not-yet-called, and default-backed sequences,
-- plus an ordinary database without any sequence.
-- @session:id=2&user=seqso35099_a:test_user&password=111
create database seqso_plain;
use seqso_plain;
create sequence p as bigint increment by 2 start with 10 no cycle;
select nextval('p');
select * from p;
create sequence q as bigint increment by 5 start with 7 no cycle;
select last_seq_num, is_called from q;
create sequence d as bigint increment by 3 start with 20 no cycle;
select nextval('d');
create table t_default (id bigint primary key default nextval('d'), v int);
create database ordinary_db;
create table ordinary_db.t (v int);
insert into ordinary_db.t values (1);

-- @session:id=4&user=seqso35099_c:test_user&password=111
create database seqfree_db;
create table seqfree_db.t (v int);
insert into seqfree_db.t values (42);

-- @session
create snapshot seqso35099_a_sp for account seqso35099_a;
create snapshot seqso35099_c_sp for account seqso35099_c;

-- A tenant cannot use the sys-only cross-account entry point. The rejected
-- operation leaves the source sequence untouched.
-- @session:id=2&user=seqso35099_a:test_user&password=111
restore account seqso35099_a{snapshot="seqso35099_a_sp"} to account seqso35099_b;
use seqso_plain;
select last_seq_num, is_called from p;

-- Same-account restore: preserve definitions and the exact allocation state.
-- @session
restore account seqso35099_a{snapshot="seqso35099_a_sp"};

-- @session:id=2&user=seqso35099_a:test_user&password=111
use seqso_plain;
select * from p;
select nextval('p');
select last_seq_num, is_called from q;
select nextval('q');
select last_seq_num, is_called from d;
insert into t_default(v) values (1);
select id, v from t_default;
select v from ordinary_db.t;

-- Cross-account restore from the original snapshot has the same initial state
-- but allocates independently from the source account.
-- @session
restore account seqso35099_a{snapshot="seqso35099_a_sp"} to account seqso35099_b;

-- @session:id=3&user=seqso35099_b:test_user&password=111
use seqso_plain;
select * from p;
select nextval('p');
select last_seq_num, is_called from q;
select nextval('q');
select last_seq_num, is_called from d;
insert into t_default(v) values (2);
select id, v from t_default;
select v from ordinary_db.t;

-- The source allocation did not move when the restored target advanced.
-- @session:id=2&user=seqso35099_a:test_user&password=111
select last_seq_num, is_called from p;

-- Database snapshot restore keeps its existing sequence behavior.
create snapshot seqso35099_db_sp for database seqso_plain;
select nextval('p');
restore database seqso_plain{snapshot="seqso35099_db_sp"};
select last_seq_num, is_called from p;
select nextval('p');
drop snapshot seqso35099_db_sp;

-- The target remains independent after the source advances again.
-- @session:id=3&user=seqso35099_b:test_user&password=111
select last_seq_num, is_called from p;

-- Sequence-free account controls retain ordinary rows in both directions.
-- @session
restore account seqso35099_c{snapshot="seqso35099_c_sp"};
restore account seqso35099_c{snapshot="seqso35099_c_sp"} to account seqso35099_d;

-- @session:id=4&user=seqso35099_c:test_user&password=111
select v from seqfree_db.t;

-- @session:id=5&user=seqso35099_d:test_user&password=111
select v from seqfree_db.t;

-- @session
drop snapshot seqso35099_a_sp;
drop snapshot seqso35099_c_sp;
drop account seqso35099_a;
drop account seqso35099_b;
drop account seqso35099_c;
drop account seqso35099_d;
select account_name from mo_catalog.mo_account where account_name like 'seqso35099_%' order by account_name;
select sname from mo_catalog.mo_snapshots where sname like 'seqso35099_%' order by sname;
