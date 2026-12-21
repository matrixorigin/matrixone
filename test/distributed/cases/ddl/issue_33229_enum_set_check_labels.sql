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

-- same-declaration generated SET target preserves the stored bitmap
create table b1 (s SET('') , g SET('') generated always as (s) stored);
insert into b1 (s) values ('');
insert into b1 (s) values (1);
select s+0 as s_ord, g+0 as g_ord from b1 order by s_ord;
update b1 set s = '' where s+0 = 1;
select s+0 as s_ord, g+0 as g_ord from b1 order by s_ord;

-- differing declarations keep label semantics
create table b2 (s SET('') , g SET('a','b') generated always as (s) stored);
insert into b2 (s) values ('');
select s+0 as s_ord, g+0 as g_ord from b2;

-- Stored CHECK still sees the ordinal under CONCAT, so it rejects 220 (#35513).
create table b3 (e ENUM('11','22'), k int primary key, constraint c3 check (CAST(CONCAT(e,'0') AS UNSIGNED)=220));
insert into b3 (k,e) values (1,'22');
select count(*) as rows_rejected from b3;
select count(*) as matched from b3 where CAST(CONCAT(e,'0') AS UNSIGNED)=220;

-- CHECK accepts 20. The query reads the label, so both the projection and filter see 220 (#35439).
create table b4 (e ENUM('11','22'), k int primary key, constraint c4 check (CAST(CONCAT(e,'0') AS UNSIGNED)=20));
insert into b4 (k,e) values (1,'22');
select k, e, CAST(CONCAT(e,'0') AS UNSIGNED) as p from b4 where CAST(CONCAT(e,'0') AS UNSIGNED)=220;
select count(*) as ordinal_matches from b4 where CAST(CONCAT(e,'0') AS UNSIGNED)=20;

-- label CHECK control
create table b5 (e ENUM('11','22'), k int primary key, constraint c5 check (e='22'));
insert into b5 (k,e) values (1,'22');
insert into b5 (k,e) values (2,'11');
select count(*) as label_rows from b5;

-- stored label materialization: authored ENUM/SET label text persists through
-- INSERT and UPDATE in a STORED VARCHAR (review 6118256363)
create table es6 (
  id int primary key,
  e enum('a','b') default 'a',
  s set('a','b') default 'a',
  ge_stored varchar(16) generated always as (cast(e as char)) stored,
  gs_stored varchar(16) generated always as (concat(s,'!')) stored
);
insert into es6 (id,e,s) values (1,'b','a,b');
select id,e,s,ge_stored,gs_stored from es6 order by id;
update es6 set e='a', s='a' where id=1;
select id,e,s,ge_stored,gs_stored from es6 order by id;

drop database if exists issue_33229;
