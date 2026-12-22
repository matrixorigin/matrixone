drop database if exists mv_binary_literal;
create database mv_binary_literal;
use mv_binary_literal;

create table src(id int primary key, k varbinary(20));
insert into src values (1, _binary 'z');

-- FORCE must use COMPLETE when the projection and group have different
-- binary literals. The matching-literal view remains eligible for FAST.
create materialized view different_literal refresh force on change as
select _binary 'A' label, count(k) n from src group by _binary 'a';
create materialized view same_literal refresh fast on change as
select _binary 'A' label, count(k) n from src group by _binary 'A';

-- @wait_expect(2, 30)
select count(*)=1 and hex(min(label))='41' and min(n)=1 as different_initial from different_literal;
-- @wait_expect(2, 30)
select count(*)=1 and hex(min(label))='41' and min(n)=1 as same_initial from same_literal;

delete from src where id=1;
-- @wait_expect(2, 30)
select count(*)=0 as different_empty from different_literal;
-- @wait_expect(2, 30)
select count(*)=0 as same_empty from same_literal;

-- Recreate the group after the earlier state was removed. FAST must never
-- substitute the grouping literal 'a' for the projected literal 'A'.
insert into src values (2, _binary 'q');
-- @wait_expect(2, 30)
select count(*)=1 and hex(min(label))='41' and min(n)=1 as different_recreated from different_literal;
-- @wait_expect(2, 30)
select count(*)=1 and hex(min(label))='41' and min(n)=1 as same_recreated from same_literal;

drop materialized view different_literal;
drop materialized view same_literal;
drop database mv_binary_literal;
