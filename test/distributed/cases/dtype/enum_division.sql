-- /, DIV and ~ read an ENUM as the number of its member, as +, - and * do
drop database if exists enum_division;
create database enum_division;
use enum_division;
create table t (id int primary key, e enum('3','1','2'), n enum('1','2','3') not null, i int, b bigint, u bigint unsigned, d decimal(10,2), f float, g double, v varchar(10), bt bit(8), bo bool, y year);
insert into t values (1, '3', '3', 10, 10, 10, 2.50, 0.5, 0.25, '4', 7, true, 2024), (2, '1', '1', -7, -7, 7, 1.00, 2, 4, '2.5', 2, true, 2000), (3, '2', '2', 0, 0, 0, 0, 0, 0, '0', 0, false, 1999), (4, null, '1', 5, null, 5, null, 1, null, null, 3, null, null);
select id, e / 2, 2 / e, e div 2, 7 div e, ~e, e / n, e div n from t order by id;
select id, e / i, i / e, e div i, i div e from t order by id;
select id, e / b, b / e, e div b, b div e from t order by id;
select id, e / u, u / e, e div u, u div e from t order by id;
select id, e / d, d / e, e div d, d div e from t order by id;
select id, e / f, f / e, e div f, f div e from t order by id;
select id, e / g, g / e, e div g, g div e from t order by id;
select id, e / v, v / e, e div v, v div e from t order by id;
select id, e / bt, bt / e, e div bt, bt div e from t order by id;
select id, e / bo, bo / e, e div bo, bo div e from t order by id;
select id, e / y, y / e, e div y, y div e from t order by id;
select e / 0, e div 0, e / null, e div null from t where id = 1;
-- in filters, groups, aggregates and other expressions
select id from t where e / 2 > 0.5 order by id;
select id from t where e div 2 = 1 order by id;
select id from t where ~e = 18446744073709551614 order by id;
select n div 2 as h, count(*), sum(e / 2) from t group by n div 2 order by h;
select id, (e + 1) / 2, -(e / 2), round(e / 3, 2), if(id < 3, e, n) / 2 from t order by id;
prepare p from 'select id, e / ?, e div ?, ? / e from t order by id';
set @a = 2;
execute p using @a, @a, @a;
deallocate prepare p;
create table c as select id, e / 2 as q, e div 2 as w, ~e as z from t;
show columns from c;
select * from c order by id;
-- blocks written to storage are filtered by their smallest and largest value
create table s (id int primary key, e enum('3','1','2'));
insert into s select result, 1 + result % 3 from generate_series(1, 20000) g;
-- @ignore:0
select mo_ctl('dn', 'flush', 'enum_division.s');
select count(*) from s where e / 2 > 1;
select count(*) from s where e div 2 = 0;
select count(*) from s where ~e < 18446744073709551613;
select sum(e / 2), sum(e div 2) from s;
drop database enum_division;
