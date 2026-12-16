drop database if exists mv_review_27615_unsigned_mode;
create database mv_review_27615_unsigned_mode;
use mv_review_27615_unsigned_mode;

create table src(id int primary key, u bigint unsigned, s bigint);
insert into src values (1, 3, 1);
set session sql_mode = 'NO_UNSIGNED_SUBTRACTION';

-- A refresh worker cannot preserve the defining session's signed result for u - s.
create materialized view mv_unsigned refresh complete on change as select id, u - s as delta from src;

create table src_narrow(id int primary key, u int unsigned, s smallint unsigned);
insert into src_narrow values (1, 3, 1);
create materialized view mv_narrow refresh complete on change as select id, u - s as delta from src_narrow;

-- Signed-only subtraction has the same domain in both sessions and remains supported.
create materialized view mv_signed refresh complete on change as select id, s - 2 as delta from src;
-- @wait_expect(2, 60)
select count(*) = 1 and min(delta) = -1 as initial_signed from mv_signed;
insert into src values (2, 0, -1);
-- @wait_expect(2, 60)
select count(*) = 2 and min(delta) = -3 and max(delta) = -1 as tail_signed from mv_signed;

set session sql_mode = '';
drop database mv_review_27615_unsigned_mode;
