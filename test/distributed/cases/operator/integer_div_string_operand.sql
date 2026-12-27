-- @suite

-- @case
-- @desc: DIV with two string operands, a string and NULL, or FLOAT and JSON computes in DOUBLE, as next to a number (MySQL results)
-- @label:bvt

drop database if exists integer_div_string_operand;
create database integer_div_string_operand;
use integer_div_string_operand;

create table t (id int primary key, v varchar(20), c char(20), x text, f float, j json);
insert into t values (1, '7', '7', '7', 7, '2'), (2, '-7', '2', '2.5', -7.5, '-2'), (3, '0', '0', '0', 0, '0'), (4, null, null, null, null, null);

select id, v div v, v div c, c div v, c div x, x div c, v div x, x div v from t order by id;
select id, f div j, j div f, f / j, j / f from t order by id;
select '7' div '2', '-7' div '2', '7.9' div '2', null div '7', '7' div null;
select id from t where v div c = 1 order by id;

prepare p from 'select id, v div ?, ? div x from t order by id';
set @a = '2';
execute p using @a, @a;
deallocate prepare p;
prepare p from 'select ''7'' div ?';
set @a = 2;
execute p using @a;
deallocate prepare p;

drop database if exists integer_div_string_operand;
