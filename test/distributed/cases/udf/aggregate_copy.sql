-- Copies of user-defined aggregates: database clone (same and cross
-- account), database and account snapshot restore. A copy stays an
-- AGGREGATE, and calls the copy's own UDFs.
drop database if exists uda_cp_src;
drop database if exists uda_cp_dst;
drop snapshot if exists uda_cp_snap;
drop snapshot if exists uda_cp_acc_snap;
drop account if exists uda_cp_acc;
create database uda_cp_src;
use uda_cp_src;
create table t (g int, a bigint, s varchar(10));
insert into t values (1, 1, 'x'), (1, 2, 'y'), (2, 5, 'z');
create function add2(a bigint, b bigint) returns bigint language sql as '$1 + $2';
create aggregate s_b (bigint) (sfunc = '+', stype = bigint, combinefunc = '+');
create aggregate s_u (bigint) (sfunc = add2, stype = bigint, combinefunc = add2, initcond = '0');
create aggregate cat (varchar) (sfunc = concat, stype = text, initcond = 'p:');
select g, s_b(a), s_u(a), cat(s) from t group by g order by g;

-- clone in the same account
create database uda_cp_dst clone uda_cp_src;
select name, type from mo_catalog.mo_user_defined_function where db = 'uda_cp_dst' order by name;
-- the clone calls its own add2: dropping the source does not affect it
drop database uda_cp_src;
use uda_cp_dst;
select g, s_b(a), s_u(a), cat(s) from t group by g order by g;
-- and add2 is now a dependency of the clone's aggregate
drop function add2(bigint, bigint);

-- database snapshot restore
create snapshot uda_cp_snap for database uda_cp_dst;
drop database uda_cp_dst;
restore database uda_cp_dst{snapshot = 'uda_cp_snap'};
use uda_cp_dst;
select name, type from mo_catalog.mo_user_defined_function where db = 'uda_cp_dst' order by name;
select g, s_b(a), s_u(a), cat(s) from t group by g order by g;

-- clone to another account
create account uda_cp_acc admin_name 'admin' identified by '111';
create database uda_cp_x clone uda_cp_dst {snapshot = 'uda_cp_snap'} to account uda_cp_acc;
-- @session:id=1&user=uda_cp_acc:admin&password=111
use uda_cp_x;
select name, type from mo_catalog.mo_user_defined_function where db = 'uda_cp_x' order by name;
select g, s_b(a), s_u(a), cat(s) from t group by g order by g;
-- @session
-- account snapshot restore
create snapshot uda_cp_acc_snap for account uda_cp_acc;
-- @session:id=1&user=uda_cp_acc:admin&password=111
drop database uda_cp_x;
-- @session
restore account uda_cp_acc{snapshot = 'uda_cp_acc_snap'};
-- @session:id=1&user=uda_cp_acc:admin&password=111
use uda_cp_x;
select name, type from mo_catalog.mo_user_defined_function where db = 'uda_cp_x' order by name;
select g, s_b(a), s_u(a), cat(s) from t group by g order by g;
-- @session
drop snapshot uda_cp_acc_snap;
drop snapshot uda_cp_snap;
drop account uda_cp_acc;
drop database uda_cp_dst;
