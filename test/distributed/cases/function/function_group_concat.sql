-- @suit
-- @cASe
-- @test function group_concat(str,delim,count)
-- @label:bvt


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_01;

CREATE TABLE group_concat_01 (grp int,
a bigint unsigned,
c char(10) NOT NULL,
d char(10) NOT NULL);

INSERT INTO group_concat_01 VALUES (1,1,'a','a');
INSERT INTO group_concat_01 VALUES (2,2,'b','a');
INSERT INTO group_concat_01 VALUES (2,3,'c','b');
INSERT INTO group_concat_01 VALUES (3,4,'E','a');
INSERT INTO group_concat_01 VALUES (3,5,'C','b');
INSERT INTO group_concat_01 VALUES (3,6,'D','b');
INSERT INTO group_concat_01 VALUES (3,7,'d','d');
INSERT INTO group_concat_01 VALUES (3,8,'d','d');
INSERT INTO group_concat_01 VALUES (3,9,'D','c');


-- Test of MO simple request
SELECT grp,group_concat(c) FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(c) FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(a,c) FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat("(",a,":",c,")") FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(NULL) FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(a,NULL) FROM group_concat_01 GROUP BY grp;
SELECT group_concat(NULL) FROM group_concat_01;
SELECT group_concat(a,c,NULL) FROM group_concat_01;
SELECT group_concat(a,NULL) FROM group_concat_01;


-- Test of MO with options
SELECT grp,group_concat(c separator ",") FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(c separator "---->") FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(c ORDER BY c) FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(c ORDER BY c DESC) FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(d ORDER BY a) FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(d ORDER BY a DESC) FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(c ORDER BY 1) FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(c ORDER BY c separator ",") FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(c ORDER BY c DESC separator ",") FROM group_concat_01 GROUP BY grp;
SELECT grp,group_concat(c ORDER BY grp DESC) FROM group_concat_01 GROUP BY grp ORDER BY grp;


-- Test transfer to real values
SELECT grp, group_concat(a separator "")+0 FROM group_concat_01 GROUP BY grp;
SELECT grp, group_concat(a separator "")+0.0 FROM group_concat_01 GROUP BY grp;
SELECT grp, ROUND(group_concat(a separator "")) FROM group_concat_01 GROUP BY grp;


-- Test errors
SELECT group_concat(sum(c)) FROM group_concat_02 group by grp;
SELECT grp,group_concat(c order by 2) FROM group_concat_02 group by grp;


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_03;
DROP TABLE IF EXISTS group_concat_04;
CREATE TABLE group_concat_03 ( URL_ID int(11), URL varchar(80));
CREATE TABLE group_concat_04 ( REQ_ID int(11), URL_ID int(11));

INSERT INTO group_concat_03 values (4,'www.host.com');
INSERT INTO group_concat_03 values (5,'www.google.com');
INSERT INTO group_concat_03 values (5,'www.help.com');
INSERT INTO group_concat_04 values (1,4);
INSERT INTO group_concat_04 values (5,4);
INSERT INTO group_concat_04 values (5,5);

SELECT REQ_ID, group_concat(URL) AS URL FROM group_concat_03, group_concat_04 WHERE group_concat_04.URL_ID = group_concat_03.URL_ID group by REQ_ID;


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_05;
DROP TABLE IF EXISTS group_concat_06;
CREATE TABLE group_concat_05(id int);
CREATE TABLE group_concat_06(id int);
INSERT INTO group_concat_05 values(0),(1);

-- check zero rows
SELECT group_concat(group_concat_05.id) FROM group_concat_05,group_concat_06;


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_07;
CREATE TABLE group_concat_07(bar varchar(32));
INSERT INTO group_concat_07 values('tesgroup_concat_08');
INSERT INTO group_concat_07 values('tesgroup_concat_09');
SELECT group_concat(bar order by concat(bar,bar)) FROM group_concat_07;
SELECT group_concat(bar order by concat(bar,bar) ASC) FROM group_concat_07;

-- Abnormal test
SELECT bar FROM group_concat_07 HAVING group_concat(bar)='';
SELECT bar FROM group_concat_07 HAVING instr(group_concat(bar), "test") > 0;
SELECT bar FROM group_concat_07 HAVING instr(group_concat(bar order by concat(bar,bar) desc), "tesgroup_concat_09,tesgroup_concat_08") > 0;


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_08;
DROP TABLE IF EXISTS group_concat_09;

CREATE TABLE group_concat_08 (id1 tinyint(4) NOT NULL, id2 tinyint(4) NOT NULL);
INSERT INTO group_concat_08 VALUES (1, 1);
INSERT INTO group_concat_08 VALUES (1, 2);
INSERT INTO group_concat_08 VALUES (1, 3);
INSERT INTO group_concat_08 VALUES (1, 4);
INSERT INTO group_concat_08 VALUES (1, 5);
INSERT INTO group_concat_08 VALUES (2, 1);
INSERT INTO group_concat_08 VALUES (2, 2);
INSERT INTO group_concat_08 VALUES (2, 3);

CREATE TABLE group_concat_09 (id1 tinyint(4) NOT NULL);
INSERT INTO group_concat_09 VALUES (1);
INSERT INTO group_concat_09 VALUES (2);
INSERT INTO group_concat_09 VALUES (3);
INSERT INTO group_concat_09 VALUES (4);
INSERT INTO group_concat_09 VALUES (5);

SELECT group_concat_08.id1, GROUP_CONCAT(group_concat_08.id2 ORDER BY group_concat_08.id2 ASC) AS concat_id FROM group_concat_08, group_concat_09 WHERE group_concat_08.id1 = group_concat_09.id1 AND group_concat_08.id1=1 GROUP BY group_concat_08.id1;
SELECT group_concat_08.id1, GROUP_CONCAT(group_concat_08.id2 ORDER BY group_concat_08.id2 ASC) AS concat_id FROM group_concat_08, group_concat_09 WHERE group_concat_08.id1 = group_concat_09.id1 GROUP BY group_concat_08.id1;


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_10;
CREATE TABLE group_concat_10 (s1 char(10), s2 int not null);
INSERT INTO group_concat_10 values ('a',2);
INSERT INTO group_concat_10 values ('b',2);
INSERT INTO group_concat_10 values ('c',1);
INSERT INTO group_concat_10 values ('a',3);
INSERT INTO group_concat_10 values ('b',4);
INSERT INTO group_concat_10 values ('c',4);

-- distinct
SELECT group_concat(distinct s1) FROM group_concat_10;


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_11;
DROP TABLE IF EXISTS group_concat_12;
CREATE TABLE group_concat_11 (a int, c int);
INSERT INTO group_concat_11 values (1, 2);
INSERT INTO group_concat_11 values (2, 3);
INSERT INTO group_concat_11 values (2, 4);
INSERT INTO group_concat_11 values (3, 5);

CREATE TABLE group_concat_12 (a int, c int);
INSERT INTO group_concat_12 values (1, 5);
INSERT INTO group_concat_12 values (2, 4);
INSERT INTO group_concat_12 values (3, 3);
INSERT INTO group_concat_12 values (3, 3);

-- subqueris
SELECT group_concat(c) FROM group_concat_11;
SELECT group_concat_12.a,group_concat_12.c FROM group_concat_12,group_concat_11 where group_concat_12.a=group_concat_11.a;
SELECT group_concat(c order by (SELECT mid(group_concat(c order by a),1,5) FROM group_concat_12 where group_concat_12.a=group_concat_11.a) desc) as grp FROM group_concat_11;
SELECT group_concat((SELECT c FROM group_concat_12 where group_concat_12.a=group_concat_11.a) order by 1) as grp FROM group_concat_11;
SELECT group_concat(coalesce((SELECT c FROM group_concat_12 where group_concat_12.a=group_concat_11.a), '') order by 1) as grp FROM group_concat_11;
SELECT group_concat(group_concat_11.c order by coalesce((SELECT c FROM group_concat_12 where group_concat_12.a=group_concat_11.a), '')) as grp FROM group_concat_11;


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_13;
DROP TABLE IF EXISTS group_concat_14;
CREATE TABLE group_concat_13 ( a int );
CREATE TABLE group_concat_14 ( a int );
INSERT INTO group_concat_13 VALUES (1), (2);
INSERT INTO group_concat_14 VALUES (1), (2);

-- union
SELECT GROUP_CONCAT(group_concat_13.a*group_concat_14.a ORDER BY group_concat_14.a) FROM group_concat_13, group_concat_14 GROUP BY group_concat_13.a;


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_15;
CREATE TABLE group_concat_15 (a int, b text);
INSERT INTO group_concat_15 values (1, 'bb');
INSERT INTO group_concat_15 values (1, 'ccc');
INSERT INTO group_concat_15 values (1, 'a');
INSERT INTO group_concat_15 values (1, 'bb');
INSERT INTO group_concat_15 values (1, 'ccc');
INSERT INTO group_concat_15 values (2, 'BB');
INSERT INTO group_concat_15 values (2, 'CCC');
INSERT INTO group_concat_15 values (2, 'A');
INSERT INTO group_concat_15 values (2, 'BB');
INSERT INTO group_concat_15 values (2, 'CCC');

-- join test
SELECT group_concat(b) FROM group_concat_15 group by a;
SELECT group_concat(distinct b) FROM group_concat_15 group by a;
SELECT group_concat(b) FROM group_concat_15 group by a;
SELECT group_concat(distinct b) FROM group_concat_15 group by a;


-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_16;
DROP TABLE IF EXISTS group_concat_17;
CREATE TABLE group_concat_16 (
aID smallint(5) unsigned NOT NULL auto_increment,
sometitle varchar(255) NOT NULL default '',
bID smallint(5) unsigned NOT NULL,
PRIMARY KEY  (aID),
UNIQUE KEY sometitle (sometitle)
);
INSERT INTO group_concat_16 SET sometitle = 'title1', bID = 1;
INSERT INTO group_concat_16 SET sometitle = 'title2', bID = 1;

CREATE TABLE group_concat_17 (
bID smallint(5) unsigned NOT NULL auto_increment,
somename varchar(255) NOT NULL default '',
PRIMARY KEY  (bID),
UNIQUE KEY somename (somename)
);
INSERT INTO group_concat_17 SET somename = 'test';

-- join
SELECT COUNT(*), GROUP_CONCAT(DISTINCT group_concat_17.somename SEPARATOR ' |')
FROM group_concat_16 JOIN group_concat_17 ON group_concat_16.bID = group_concat_17.bID;
INSERT INTO group_concat_17 SET somename = 'tesgroup_concat_17';
SELECT COUNT(*), GROUP_CONCAT(DISTINCT group_concat_17.somename SEPARATOR ' |')
FROM group_concat_16 JOIN group_concat_17 ON group_concat_16.bID = group_concat_17.bID;
DELETE FROM group_concat_17 WHERE somename = 'tesgroup_concat_17';
SELECT COUNT(*), GROUP_CONCAT(DISTINCT group_concat_17.somename SEPARATOR ' |')
FROM group_concat_16 JOIN group_concat_17 ON group_concat_16.bID = group_concat_17.bID;
drop table if exists g18;
create table g18 (a int);
select group_concat(a order by a) from g18;
drop table if exists g18;

-- @suite
-- @setup
DROP TABLE IF EXISTS group_concat_ordered;
CREATE TABLE group_concat_ordered (
grp INT,
val VARCHAR(20),
suffix VARCHAR(20),
x INT,
y INT
);
INSERT INTO group_concat_ordered VALUES
(1, 'a', 's3', 3, 1),
(1, 'b', 's2', 2, 3),
(1, 'c', 's1', 1, 2),
(2, 'a', 'late', 3, 0),
(2, 'b', 'middle', 2, 0),
(2, 'a', 'early', 1, 0),
(3, 'null-key', 'n', NULL, 1),
(3, 'one', 'o', 1, 2),
(3, 'two', 't', 2, 3),
(3, NULL, 'skip', 0, 4);

-- independent aggregate ordering
SELECT
GROUP_CONCAT(val, ':', suffix ORDER BY x),
GROUP_CONCAT(val ORDER BY y DESC)
FROM group_concat_ordered
WHERE grp = 1;

-- sorting precedes distinct elimination
SELECT GROUP_CONCAT(DISTINCT val ORDER BY x)
FROM group_concat_ordered
WHERE grp = 2;

-- default null placement
SELECT
GROUP_CONCAT(val ORDER BY x ASC),
GROUP_CONCAT(val ORDER BY x DESC)
FROM group_concat_ordered
WHERE grp = 3;

-- grouped multi-key ordering with a custom separator
SELECT
grp,
GROUP_CONCAT(val, ':', suffix ORDER BY x % 2 ASC, y DESC SEPARATOR '|')
FROM group_concat_ordered
WHERE grp = 1
GROUP BY grp;

PREPARE group_concat_ordered_stmt FROM
'SELECT GROUP_CONCAT(val ORDER BY x) FROM group_concat_ordered WHERE grp = ?';
SET @group_concat_ordered_grp = 1;
EXECUTE group_concat_ordered_stmt USING @group_concat_ordered_grp;
DEALLOCATE PREPARE group_concat_ordered_stmt;

DROP TABLE group_concat_ordered;

-- group_concat_max_len
drop table if exists group_concat_max_len_01;
create table group_concat_max_len_01 (id int primary key, s varchar(16));
insert into group_concat_max_len_01 values (1, 'aa'), (2, 'bb'), (3, 'cc');
set session group_concat_max_len = 1024;
prepare group_concat_max_len_stmt from 'select group_concat(s order by s separator "") from group_concat_max_len_01';
set session group_concat_max_len = 5;
create temporary table group_concat_force_recompile (id int);
execute group_concat_max_len_stmt;
show warnings;
set session group_concat_max_len = 1024;
execute group_concat_max_len_stmt;
show warnings;
deallocate prepare group_concat_max_len_stmt;
drop temporary table group_concat_force_recompile;
set session group_concat_max_len = 5;
prepare group_concat_growing_stmt from 'select group_concat(s order by s separator "") from group_concat_max_len_01';
execute group_concat_growing_stmt;
show warnings;
set session group_concat_max_len = 1024;
execute group_concat_growing_stmt;
set session group_concat_max_len = 5;
create temporary table group_concat_force_recompile (id int);
execute group_concat_growing_stmt;
deallocate prepare group_concat_growing_stmt;
drop temporary table group_concat_force_recompile;
select group_concat(s order by s separator '') from group_concat_max_len_01;
select group_concat(s) as val from group_concat_max_len_01 having false;
show warnings;
select group_concat(s) as val from group_concat_max_len_01 having count(*) < 0;
show warnings;
set @saved_branch_mode = @@sql_mode;
set session sql_mode = 'STRICT_TRANS_TABLES';
create table group_concat_branch(tag int, val varchar(16));
insert into group_concat_branch select * from (select 1 tag, 'OK' val union all select 2, group_concat(s) from group_concat_max_len_01 having count(*) < 0) u where tag = 2 and val is not null;
insert into group_concat_branch select * from (select 1 tag, 'OK' val union all select 2, group_concat(s) from group_concat_max_len_01) u where tag = 1 and val is not null;
select * from group_concat_branch;
drop table group_concat_branch;
set session sql_mode = @saved_branch_mode;
set session group_concat_max_len = 1024;
drop table group_concat_max_len_01;

-- Independent calls report each cut, including a cut inside a multibyte value.
drop table if exists group_concat_flags;
create table group_concat_flags(k bool,q bool,v varchar(8));
insert into group_concat_flags values(false,true,'a'),(true,true,'b');
select group_concat(v) as g,case when (k <=> false) or q then 1 else 0 end as projected from group_concat_flags group by k,q order by case when k <=> (false or q) then 1 else 0 end,k desc limit 1;
drop table group_concat_flags;
drop table if exists group_concat_warning_01;
create table group_concat_warning_01 (id int primary key, s varchar(16));
insert into group_concat_warning_01 values (1, 'éé'), (2, '中中'), (3, 'abcd');
set session group_concat_max_len = 8;
select group_concat(s order by id separator '|') as val, hex(group_concat(s order by id separator '|')) as bytes_hex
from group_concat_warning_01;
show warnings;

-- A cut in the SELECT must not relax strict assignment of an invalid ENUM.
set @group_concat_saved_mode = @@sql_mode;
set session sql_mode = 'STRICT_TRANS_TABLES';
drop table if exists group_concat_warning_dst;
create table group_concat_warning_dst (e enum('A','B'), val varchar(16));
insert into group_concat_warning_dst select 'C', group_concat(s order by id separator '|') from group_concat_warning_01;
select count(*) as rows_written from group_concat_warning_dst;

-- ORDER BY reuses the selected call. Strict writes fail even without retained warnings.
set session group_concat_max_len = 4;
update group_concat_warning_01 set s = 'abcde' where id = 1;
select group_concat(s order by id) as g from group_concat_warning_01 order by group_concat(s order by id);
show warnings;
select group_concat(s order by id) as g from group_concat_warning_01 order by g;
show warnings;
insert into group_concat_warning_dst select 'A', group_concat(s) from group_concat_warning_01 where id = 1;
show warnings;
set session max_error_count = 0;
set session sql_mode = 'STRICT_ALL_TABLES';
insert into group_concat_warning_dst select 'A', group_concat(s order by id) from group_concat_warning_01;
select count(*) as rows_written from group_concat_warning_dst;
set session max_error_count = default;
insert ignore into group_concat_warning_dst select 'A', group_concat(s order by id) from group_concat_warning_01;
show warnings;
set session sql_mode = '';
insert into group_concat_warning_dst select 'B', group_concat(s order by id) from group_concat_warning_01;
show warnings;
select e, val from group_concat_warning_dst order by e;
drop table group_concat_warning_dst;

-- Wrapped projections, independent calls and write policy.
drop table if exists group_concat_policy;
drop table if exists group_concat_ct;
create table group_concat_policy (g varchar(20));
set session sql_mode = 'STRICT_TRANS_TABLES';
select distinct hex(group_concat(s)) as g from group_concat_warning_01 where id = 1 order by hex(group_concat(s));
show warnings;
select distinct lower(hex(group_concat(s))) as g from group_concat_warning_01 where id = 1 order by lower(hex(group_concat(s)));
show warnings;
select group_concat(s) as g from group_concat_warning_01 where id = 1 order by hex(group_concat(s));
show warnings;
select group_concat(s) as g from group_concat_warning_01 where id = 1 order by hex(group_concat(group_concat_warning_01.`s`));
show warnings;
select group_concat(s) as g from group_concat_warning_01 where id = 1 order by 1;
show warnings;
select group_concat(s) as g from group_concat_warning_01 where id = 1 order by hex(g);
show warnings;
select group_concat(s) as g from group_concat_warning_01 where id = 1 order by hex(group_concat('abcde'));
show warnings;
select group_concat(s) as g, group_concat(s) as h from group_concat_warning_01 where id = 1 order by hex(group_concat(s));
show warnings;
select group_concat(s) as g from group_concat_warning_01 where id = 1 group by id order by hex(group_concat(s));
show warnings;
select distinct hex(group_concat(s)) as g from group_concat_warning_01 where id = 1 group by id order by hex(group_concat(s));
show warnings;
select id, group_concat(s) as g from group_concat_warning_01 where id = 1 group by id with rollup order by grouping(id), g;
show warnings;
select id, group_concat(s) as g from group_concat_warning_01 where id = 1 group by id with rollup order by grouping(id) + length(g);
show warnings;
prepare gc_params from 'select group_concat(concat(s, ?)) as g from group_concat_warning_01 where id = 1 order by hex(group_concat(concat(s, ?)))';
set @gc_suffix = 'x';
execute gc_params using @gc_suffix, @gc_suffix;
show warnings;
deallocate prepare gc_params;
set @gc_suffix = null;
insert into group_concat_policy values ('sentinel'), ('abcd');
set session max_error_count = 0;
update group_concat_policy set g = (select group_concat(s) from group_concat_warning_01 where id = 1);
replace into group_concat_policy select group_concat(s) from group_concat_warning_01 where id = 1;
delete from group_concat_policy where g = (select group_concat(s) from group_concat_warning_01 where id = 1);
create table group_concat_ct as select group_concat(s) as g from group_concat_warning_01 where id = 1;
select count(*) as leaked from information_schema.tables where table_schema = database() and table_name = 'group_concat_ct';
select g from group_concat_policy order by g;
set session max_error_count = default;
delete ignore from group_concat_policy where g = (select group_concat(s) from group_concat_warning_01 where id = 1);
show warnings;
select g from group_concat_policy;
update ignore group_concat_policy set g = (select group_concat(s) from group_concat_warning_01 where id = 1);
show warnings;
select g from group_concat_policy;
set session sql_mode = '';
delete from group_concat_policy where g = (select group_concat(s) from group_concat_warning_01 where id = 1);
show warnings;
replace into group_concat_policy select group_concat(s) from group_concat_warning_01 where id = 1;
show warnings;
update group_concat_policy set g = (select group_concat(s) from group_concat_warning_01 where id = 1);
show warnings;
create table group_concat_ct as select group_concat(s) as g from group_concat_warning_01 where id = 1;
show warnings;
select g from group_concat_ct;
drop table group_concat_ct;
insert into group_concat_policy select group_concat(s) from group_concat_warning_01 where id = 1 returning g;
show warnings;
drop table group_concat_policy;
set session sql_mode = @group_concat_saved_mode;
set session group_concat_max_len = 1024;
drop table group_concat_warning_01;
set @group_concat_ordered_grp = null;
set @group_concat_saved_mode = null;
drop table group_concat_01, group_concat_03, group_concat_04, group_concat_05, group_concat_06, group_concat_07, group_concat_08, group_concat_09, group_concat_10, group_concat_11, group_concat_12, group_concat_13, group_concat_14, group_concat_15, group_concat_16, group_concat_17;
