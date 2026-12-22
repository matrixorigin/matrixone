-- #35512: a string operand next to an ENUM or SET converts to DOUBLE, not to the 16-bit ordinal or the bitmap
drop database if exists enum_set_string_arithmetic;
create database enum_set_string_arithmetic;
use enum_set_string_arithmetic;
create table t (id int primary key, e enum('1','9'), s set('1','9'), v varchar(20), c char(20), x text);
insert into t values
(1, '9', '9', '90000', '90000', '90000'),
(2, '9', '1,9', '-3', '-3', '-3'),
(3, '1', '9', '1.5', '1.5', '1.5'),
(4, '9', '9', '7', '7', '7'),
(5, '9', '9', null, null, null),
(6, null, null, '90000', '90000', '90000');

-- ENUM on both sides
select id, e + v, v + e, e - v, v - e, e * v, v * e, e % v, v % e from t order by id;
select id, e + c, c - e, e * x, x % e from t order by id;
-- SET on both sides
select id, s + v, v + s, s - v, v - s, s * v, v * s, s % v, v % s from t order by id;
select id, s + c, c - s, s * x, x % s from t order by id;

-- literals and string functions
select e + '90000', '-1.5' * e, s - '90000', '2.5' % s from t where id = 1;
select e + '7abc', s + '1e2', e + '', s * null from t where id = 1;
select e % concat(v, '0'), concat(v, '') + s, substring(v, 1, 2) - e from t where id = 1;

-- the result in other clauses
select id from t where e + v = 90002 order by id;
select id from t where v % s = 0 order by id;
select sum(e + v), max(v - s) from t;
select id, e + v as total from t order by total desc, id;
select a.id, b.id from t a join t b on a.e + b.v = 90002 order by a.id, b.id;
select cast(e + v as signed), (e + v) * 2, e + v + s from t where id = 1;

-- a selector returns the stored number
select id, if(id > 0, e, 1) + v, nullif(e, 1) % v, v - coalesce(s, 1) from t order by id;

-- prepared parameters and user variables
prepare p from 'select e + ?, ? - s from t where id = 1';
set @a = '90000', @b = '-1.5', @c = 70000, @d = null;
execute p using @a, @a;
execute p using @b, @b;
execute p using @c, @c;
execute p using @d, @d;
deallocate prepare p;
select e + @a, @b - s from t where id = 1;

-- numeric operands keep the integer domain
select e + id, s * id, e % cast('90000' as unsigned), e + 1.25 from t where id = 1;

-- HEX and BIT literals are exact integers
select 0x20000000000001 % s, s + 0x20000000000001, e * b'11' from t where id = 1;

-- short strings have their own storage type
create table short_text (e enum('1','9'), s set('1','9'), v varchar(4) collate utf8mb4_bin, c char(2) collate utf8mb4_bin);
insert into short_text values ('9', '9', '1.5', '-3');
select e + v, v % s, c - e, s * c from short_text;

-- stored definitions keep their existing binding (#35513)
create table g (id int primary key, e enum('1','9'), v varchar(20), a bigint generated always as (e + v) stored, check (e + v < 100));
insert into g (id, e, v) values (1, '9', '7');
insert into g (id, e, v) values (2, '9', '90000');
select * from g;
drop database enum_set_string_arithmetic;
