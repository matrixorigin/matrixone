-- Python functions that return several values (issue #34440): a SCALAR
-- handler returns a tuple per row (None: all NULL), a VECTOR handler a tuple
-- of arrays. The worker checks every value and returns the one picked.
drop database if exists udf_python_multi_value;
create database udf_python_multi_value;
use udf_python_multi_value;
create table t (a int, b varchar(10));
insert into t values (1, 'x'), (2, 'yy'), (null, 'zzz'), (4, null);

create function py_pair(x int, s varchar(10)) returns (dbl bigint, msg varchar(20)) language python as 'def py_pair(ctx, x, s): return None if x is None else (x * 2, (s or "") + "!")' handler 'py_pair';
select a, b, py_pair(a, b).dbl, py_pair(a, b).2, py_pair(a, b).MSG from t order by a;
select a from t where py_pair(a, b).1 > 3 order by a;

create function py_vec(x int) returns (lo int, hi int) language python as 'py_vec = lambda ctx, x: (__import__("pyarrow.compute").compute.subtract(x, __import__("pyarrow").scalar(1, __import__("pyarrow").int32())), __import__("pyarrow.compute").compute.add(x, __import__("pyarrow").scalar(1, __import__("pyarrow").int32())))' handler 'py_vec' mode vector;
select a, py_vec(a).lo, py_vec(a).hi from t order by a;

-- Errors: whole call, value out of range, wrong shape or type.
select py_pair(1, 'a');
select py_pair(1, 'a').3;
create function py_short(x int) returns (bigint, bigint) language python as 'def py_short(ctx, x): return (x,)' handler 'py_short';
select py_short(a).1 from t;
create function py_type(x int) returns (bigint, double) language python as 'def py_type(ctx, x): return (x, "no")' handler 'py_type';
select py_type(a).1 from t;
create function py_vbad(x int) returns (int, int) language python as 'def py_vbad(ctx, x): return x' handler 'py_vbad' mode vector;
select py_vbad(a).1 from t;

-- Views, REPLACE and prepared statements.
create view v as select a, py_pair(a, b).msg as m from t;
select * from v order by a;
prepare s1 from 'select py_pair(a, b).dbl from t order by a';
execute s1;
create or replace function py_pair(x int, s varchar(10)) returns (total bigint, msg varchar(20)) language python as 'def py_pair(ctx, x, s): return (x, s)' handler 'py_pair';
execute s1;
select * from v order by a;
deallocate prepare s1;
drop view v;
select name, rettype from mo_catalog.mo_user_defined_function where db = 'udf_python_multi_value' and name in ('py_pair', 'py_vec') order by name;

-- Clone.
drop database if exists udf_python_multi_value_clone;
create database udf_python_multi_value_clone clone udf_python_multi_value;
use udf_python_multi_value_clone;
select py_pair(3, 'z').total, py_pair(3, 'z').msg, py_vec(3).hi;
drop database udf_python_multi_value_clone;

-- Account restore.
drop snapshot if exists udf_python_multi_value_snapshot;
drop account if exists udf_python_multi_value_target;
drop account if exists udf_python_multi_value_source;
create account udf_python_multi_value_source admin_name = 'udf_admin' identified by '111';
create account udf_python_multi_value_target admin_name = 'udf_admin' identified by '111';
-- @session:id=1&user=udf_python_multi_value_source:udf_admin&password=111
create database udf_restore;
use udf_restore;
create function r_pair(x int) returns (lo int, hi int) language python as 'def r_pair(ctx, x): return (x - 1, x + 1)' handler 'r_pair';
select r_pair(5).lo, r_pair(5).hi;
-- @session
create snapshot udf_python_multi_value_snapshot for account udf_python_multi_value_source;
-- @session:id=1&user=udf_python_multi_value_source:udf_admin&password=111
use udf_restore;
create or replace function r_pair(x int) returns (lo int, hi int) language python as 'def r_pair(ctx, x): return (x - 100, x + 100)' handler 'r_pair';
select r_pair(5).hi as source_value;
-- @session
restore account udf_python_multi_value_source{snapshot="udf_python_multi_value_snapshot"} to account udf_python_multi_value_target;
-- @session:id=2&user=udf_python_multi_value_target:udf_admin&password=111
use udf_restore;
select r_pair(5).lo, r_pair(5).hi;
-- @session
drop snapshot udf_python_multi_value_snapshot;
drop account udf_python_multi_value_target;
drop account udf_python_multi_value_source;

drop database udf_python_multi_value;
