-- @suite
-- @setup
drop database if exists replace_claims;
create database replace_claims;
use replace_claims;

-- A discarded input still displaced its predecessor. Reuse both freed keys.
create table r(i int primary key, k int unique);
replace into r values (1,1),(2,1),(2,2);
select * from r order by i;
insert into r values (1,1);
select * from r order by i;
truncate table r;
replace into r values (1,1),(1,2),(2,2);
select * from r order by i;

-- The middle row alone conflicts with stored row 9. Its old index entries
-- must be deleted even though row 2 is replaced a second time.
create table victims(i int primary key, k int unique, x int unique, v varchar(12), key sk(v));
insert into victims values (9,9,77,'old'), (7,8,90,'keep');
begin;
replace into victims values (1,1,3,'first'),(2,1,77,'bridge'),(2,2,4,'last');
select * from victims order by i;
insert into victims values (9,9,77,'again'), (1,1,3,'reused');
select * from victims order by i;
rollback;
select * from victims order by i;

-- Two secondary keys, nullable values and an explicitly ordered source.
create table source_rows(pos int primary key, a int, b int);
insert into source_rows values (3,2,2),(2,2,1),(1,1,1),(4,3,null),(5,4,null);
create table secondary_keys(a int, b int, unique key ub(b), unique key ua(a));
replace into secondary_keys select a,b from source_rows order by pos;
select * from secondary_keys order by a;

-- Comparison keys use the same normalized composite value as DML.
create table compound(i int primary key, k double, g int, unique key uk(k,g));
replace into compound values(1,-0.0,1),(2,0.0,1),(2,2.0,1),(3,2.0,2);
select i,g from compound order by i;

-- The delete-only mask must preserve storage types even when CASE promotes the value.
create table promoted(i int primary key, k year unique);
replace into promoted values(1,2020),(2,2020),(2,0);
select i from promoted where k = 0 order by i;
insert into promoted values(1,2020);
select i from promoted where k = 2020 order by i;
drop database replace_claims;
