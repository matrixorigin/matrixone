-- @suite
-- @case
-- @desc: #33229 / #31424 persisted CHECK and generated expressions consume the
--        ENUM/SET display label; stored ordinals stay numeric-only, and
--        rejected mutations leave the table unchanged.
-- @label:bvt

drop database if exists issue_33229;
create database issue_33229;
use issue_33229;

create table es (
  id int primary key,
  e enum('a','b') default 'a',
  s set('a','b') default 'a',
  gs varchar(16) generated always as (concat(s,'!')) virtual,
  constraint ec check (e='b'),
  constraint sc check (s='a,b')
);

-- valid member: accepted through the label CHECK
insert into es (id,e,s) values (1,'b','a,b');
select id,e,s,gs from es order by id;

-- typed rejection: invalid members never insert
-- @regex("Data truncated for ENUM value: 'x'", true)
insert into es (id,e,s) values (2,'x','a,b');
-- @regex("Data truncated for SET value: 'x'", true)
insert into es (id,e,s) values (3,'b','x');

-- CHECK rejections leave the table unchanged
-- @regex("violated", true)
insert into es (id,e,s) values (4,'a','a,b');
-- @regex("violated", true)
update es set e='a' where id=1;
-- @regex("violated", true)
update es set s='a' where id=1;
select id,e,s,gs from es order by id;

-- label-bearing update still validates through the label contract
update es set e='b', s='a,b' where id=1;
select id,e,s,gs from es order by id;

-- numeric context consumes the stored ordinal, never the label
select id, e+0 as e_ord, s+0 as s_ord from es order by id;

-- member-order mismatch: 'b' keeps its declared ordinal in enum('b','a')
create table es2 (id int, e enum('b','a') default 'b');
insert into es2 (id,e) values (1,'b');
select e, e+0 as e_ord from es2 order by id;

drop database if exists issue_33229;
