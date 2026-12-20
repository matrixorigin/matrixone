-- CREATE/DROP AGGREGATE: definitions, references and the catalog rules.
drop database if exists uda_ddl;
create database uda_ddl;
use uda_ddl;

create function avg_step(s double, n bigint, x double) returns (s double, n bigint) language starlark as 'def main(s, n, x): return (s + x, n + 1)' handler 'main';
create function avg_combine(s1 double, n1 bigint, s2 double, n2 bigint) returns (s double, n bigint) language starlark as 'def main(a, b, c, d): return (a + c, b + d)' handler 'main';
create function add_one(x bigint) returns bigint language sql as '$1 + 1';

-- UDF transitions, builtin final
create aggregate my_avg (double) (sfunc = avg_step, stype = (double, bigint), combinefunc = avg_combine, finalfunc = '/', initcond = (0, 0));
-- builtins only: strict, so no INITCOND is needed
create aggregate my_sum (bigint) (sfunc = '+', stype = bigint, combinefunc = '+');
create aggregate my_max (double) (SFUNC = greatest, STYPE = double, COMBINEFUNC = 'GREATEST');
-- no COMBINEFUNC
create aggregate my_last (bigint) (sfunc = greatest, stype = bigint);
select name, type, language, rettype from mo_catalog.mo_user_defined_function where db = 'uda_ddl' order by name;
-- @ignore:4,5
-- @sortkey:1
show function status where db = 'uda_ddl' and type = 'AGGREGATE';

-- the definition must fit together
create aggregate bad (bigint) (sfunc = 'PLUS', stype = bigint);
create aggregate bad (bigint) (sfunc = sum, stype = bigint);
create aggregate bad (bigint) (sfunc = '+', stype = (bigint, bigint), initcond = (0, 0));
create aggregate bad (double) (sfunc = avg_step, stype = (double, bigint));
create aggregate bad (decimal(10,2)) (sfunc = '+', stype = decimal(10,2));
create aggregate bad (int) (sfunc = '+', stype = bigint);
create aggregate bad (bigint) (sfunc = '+', stype = bigint, initcond = 'abc');
create aggregate bad (bigint) (sfunc = no_such_function, stype = bigint);
create aggregate bad () (sfunc = '+', stype = bigint);
create aggregate bad (bigint) (sfunc = '+', stype = bigint, sfunc = '-');

-- names: an aggregate cannot take a builtin's name, and a name is one kind of routine
create aggregate sum (bigint) (sfunc = '+', stype = bigint);
create aggregate add_one (bigint) (sfunc = '+', stype = bigint);
create function my_sum(x int) returns int language sql as '$1';
create aggregate my_sum (bigint) (sfunc = '+', stype = bigint);
create or replace aggregate my_sum (bigint) (sfunc = greatest, stype = bigint, combinefunc = greatest);
select body from mo_catalog.mo_user_defined_function where db = 'uda_ddl' and name = 'my_sum';

-- functions an aggregate calls cannot be dropped, or replaced with other return types
drop function avg_step(double, bigint, double);
create or replace function avg_combine(s1 double, n1 bigint, s2 double, n2 bigint) returns (s double, n int) language starlark as 'def main(a, b, c, d): return (a + c, b + d)' handler 'main';
create or replace function avg_combine(s1 double, n1 bigint, s2 double, n2 bigint) returns (s double, n bigint) language starlark as 'def main(a, b, c, d): return (c + a, d + b)' handler 'main';

-- DROP FUNCTION and DROP AGGREGATE do not cross
drop function my_avg(double);
drop aggregate avg_step(double, bigint, double);
drop aggregate my_avg(double);
drop aggregate my_avg(double);
drop aggregate if exists my_avg(double);
drop function avg_step(double, bigint, double);
drop aggregate my_sum(bigint);
drop aggregate my_max(double);
drop aggregate my_last(bigint);
select count(*) from mo_catalog.mo_user_defined_function where db = 'uda_ddl' and type = 'AGGREGATE';

drop database uda_ddl;
