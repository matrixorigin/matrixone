
-- test different type union, union all

drop table if exists t1;
create table t1(
a int,
b varchar(100)
);

insert into t1 values(30, 'cccc');
insert into t1 values(20, 'bbbb');
insert into t1 values(10, 'aaaa');
insert into t1 values ();
select * from t1;


drop table if exists t2;
create table t2(
col1 date,
col2 datetime,
col3 timestamp
);

insert into t2 values ();
insert into t2 values('2022-01-01', '2022-01-01', '2022-01-01');
insert into t2 values('2022-01-01', '2022-01-01 00:00:00', '2022-01-01 00:00:00.000000');
insert into t2 values('2022-01-01', '2022-01-01 00:00:00.000000', '2022-01-01 23:59:59.999999');
select * from t2;

-- test int type union all date type

(select a from t1 union all select col1 from t2) order by a;

(select a from t1 union all select col1 from t2) order by col1;

select a from t1 union all select col1 from t2;

(select a from t1 order by a) union all select col1 from t2;
(select a from t1) union all (select col1 from t2 order by col1);
(select a from t1 order by a) union all (select col1 from t2 order by col1);

(select a from t1 union all select col1 from t2) order by col1;

-- test int type union datetime type

(select a from t1 union select col2 from t2) order by a;

(select a from t1 union select col2 from t2) order by col2;

select a from t1 union select col2 from t2;

(select a from t1 order by a) union select col2 from t2;
(select a from t1) union (select col2 from t2 order by col2);
(select a from t1 order by a) union (select col2 from t2 order by col2);

(select a from t1 union select col2 from t2) order by col2;

drop table t1;
drop table t2;


-- test different length type union
drop table if exists t3;
create table t3(
a tinyint
);

insert into t3 values (20),(10),(30),(-10);

drop table if exists t4;
create table t4(
col1 smallint,
col2 smallint unsigned,
col3 float,
col4 bool
);

insert into t4 values(100, 65535, 127.0, 1);
insert into t4 values(300, 0, 1.0, 0);
insert into t4 values(500, 100, 0.0, 0);
insert into t4 values(200, 35, 127.0, 1);
insert into t4 values(200, 35, 127.44, 1);

select a from t3 union select col1 from t4;

(select a from t3) union (select col2 from t4 order by col2);

select a from t3 union select col2 from t4;

select a from t3 union select col3 from t4;

select a from t3 union select col4 from t4;

drop table t3;
drop table t4;

-- test int type and text type union varchar type and text type
drop table if exists t5;
create table t5(
a int,
b text
);

insert into t5 values (12, 'aa');
insert into t5 values (20, 'bb');
insert into t5 values (18, 'aa');
insert into t5 values (15, 'bb');

drop table if exists t6;
create table t6 (
col1 varchar(100),
col2 text
);

insert into t6 values ('aa', '11');
insert into t6 values ('bb', '22');
insert into t6 values ('cc', '33');
insert into t6 values ('dd', '44');

select a from t5 union select col1 from t6;
select a from t5 union select col2 from t6;
select b from t5 union select col1 from t6;
select b from t5 union select col2 from t6;


drop table t5;
drop table t6;

-- test subquery union, union all
drop table if exists t7;
CREATE TABLE t7 (
a int not null,
b char (10) not null
);

insert into t7 values(1,'a'),(2,'b'),(3,'c'),(3,'c');

select * from t7 union select * from t7 limit 2;

select * from (select * from t7 union select * from t7) a;

select * from (select * from t7 union all select * from t7) a;

select * from (select * from t7 union all select * from t7 limit 2) a;
select * from (select * from t7 union select * from t7 limit 2) a;

select * from (select * from t7 union select * from t7 where a > 1) a;
select * from (select * from t7 union all select * from t7 where a > 1) a;

select * from (select * from t7 union select * from t7 where a < 1) a;
select * from (select * from t7 union all select * from t7 where a < 1) a;

select * from (select * from t7 where a > 1 union select * from t7 where a < 1) a;
select * from (select * from t7 where a > 1 union all select * from t7 where a < 1) a;

select * from (select * from t7 where a >=1 union select * from t7 where a <= 1) a;
select * from (select * from t7 where a >=1 union all select * from t7 where a <= 1) a;

select * from (select * from t7 where a between 1 and 3 union select * from t7 where a <= 1) a;
select * from (select * from t7 where a between 1 and 3 union all select * from t7 where a <= 1) a;

select * from (select * from t7 where a between 1 and 3 union all select * from t7 where a between 3 and 1) a;
select * from (select * from t7 where a between 1 and 3 union all select * from t7 where a between 3 and 1) a;

drop table t7;


-- test union distinct, union all, union
create table t8(a int);
create table t9(a int);
create table t10(a int);
insert into t8 values(1),(1);
insert into t9 values(2),(2);
insert into t10 values(3),(3);

select * from t8 union distinct select * from t9 union all select * from t10;

select * from t8 union distinct select * from t9 union distinct select * from t10;

select * from (select * from t8 union distinct select * from t9 union all select * from t10) X;

select * from t8 union select * from t9 intersect select * from t10;
select * from t8 union select * from t9 minus select * from t10;
(select * from t8 union select * from t9) intersect select * from t10;
(select * from t8 union select * from t9) minus select * from t10;
drop table t8;
drop table t9;
drop table t10;


-- test select ... union select case ... when ...;
SELECT 'case+union+test' UNION
SELECT CASE '1' WHEN '2' THEN 'BUG' ELSE 'nobug' END;

select 'case+union+tet' union
SELECT CASE '1' WHEN '1' THEN 'BUG' ELSE 'nobug' END;

SELECT 1, 2 UNION SELECT 'a', 'b' ORDER BY 1;


-- test union and concat function
select 'a' union select concat('a', -4);
select 'a' union select concat('a', -4.5);
select 'a' union select concat('a', -(4 + 1));
select 'a' union select concat('a', 4 - 5);
select 'a' union select concat('a', -'3');
select 'a' union select concat('a', -concat('3',4));
select 'a' union select concat('a', -0);
select 'a' union select concat('a', -0.0);
select 'a' union select concat('a', -0.0000);

select concat((select x from (select 'a' as x) as t1 ),
(select y from (select 'b' as y) as t2 )) from (select 1 union select 2 )
as t3;

drop table if exists t11;
create table t11(f1 varchar(6));
insert into t11 values ("123456");
select concat(f1, 2) a from t11 union select 'x' a from t11;
drop table t11;


-- test union all, where
drop table if exists t12;
create table t12 (EVENT_ID int auto_increment primary key,  LOCATION char(20));
insert into t12 values (NULL,"Mic-4"),(NULL,"Mic-5"),(NULL,"Mic-6");
SELECT LOCATION FROM t12 WHERE EVENT_ID=2 UNION ALL  SELECT LOCATION FROM t12 WHERE EVENT_ID=3;
SELECT LOCATION FROM t12 WHERE EVENT_ID=2 UNION ALL  SELECT LOCATION FROM t12 WHERE EVENT_ID=3;
SELECT LOCATION FROM t12 WHERE EVENT_ID=2 UNION ALL  SELECT LOCATION FROM t12 WHERE EVENT_ID=3;
drop table t12;


-- test union prepare
drop table if exists t13;
create table t13 (a int primary key);
insert into t13 values (1);
select * from t13 where 3 in (select (1+1) union select 1);
select * from t13 where 3 in (select (1+2) union select 1);
prepare st_18492 from 'select * from t13 where 3 in (select (1+1) union select 1)';
execute st_18492;

prepare st_18493 from 'select * from t13 where 3 in (select (2+1) union select 1)';
execute st_18493;

deallocate prepare st_18492;
deallocate prepare st_18493;
drop table t13;

select cast(a as DECIMAL(3,2))
 from (select 11.1234 as a
  UNION select 11.1234
  UNION select 11.1234
 ) t;

drop table if exists t14;
CREATE TABLE t14 (
  `pseudo` char(35) NOT NULL default '',
  `pseudo1` char(35) NOT NULL default '',
  `same` tinyint(1) unsigned NOT NULL default '1',
  PRIMARY KEY  (`pseudo1`),
  KEY `pseudo` (`pseudo`)
);

INSERT INTO t14 (pseudo,pseudo1,same) VALUES
('joce', 'testtt', 1),('joce', 'tsestset', 1),('dekad', 'joce', 1);

SELECT pseudo FROM t14 WHERE pseudo1='joce' UNION SELECT pseudo FROM t14 WHERE pseudo='joce';
SELECT pseudo1 FROM t14 WHERE pseudo1='joce' UNION SELECT pseudo1 FROM t14 WHERE pseudo='joce';
SELECT * FROM t14 WHERE pseudo1='joce' UNION SELECT * FROM t14 WHERE pseudo='joce' order by pseudo desc,pseudo1 desc;
SELECT pseudo1 FROM t14 WHERE pseudo='joce' UNION SELECT pseudo FROM t14 WHERE pseudo1='joce';
SELECT pseudo1 FROM t14 WHERE pseudo='joce' UNION ALL SELECT pseudo FROM t14 WHERE pseudo1='joce';

drop table t14;


-- test union,union all, join, left join, right join
drop table if exists t15;

CREATE TABLE t15 (
id int(3) unsigned default '0'
);

INSERT INTO t15 (id) VALUES("1");

drop table if exists t16;
CREATE TABLE t16 (
id int(3) unsigned default '0',
id_master int(5) default '0',
text15 varchar(5) default NULL,
text16 varchar(5) default NULL
);

INSERT INTO t16 (id, id_master, text15, text16) VALUES("1", "1", "foo1", "bar1");
INSERT INTO t16 (id, id_master, text15, text16) VALUES("2", "1", "foo2", "bar2");
INSERT INTO t16 (id, id_master, text15, text16) VALUES("3", "1", NULL, "bar3");
INSERT INTO t16 (id, id_master, text15, text16) VALUES("4", "1", "foo4", "bar4");

SELECT 1 AS id_master, 1 AS id, NULL AS text15, 'ABCDE' AS text16
UNION
SELECT id_master, t16.id, text15, text16 FROM t15 LEFT JOIN t16 ON t15.id = t16.id_master;

SELECT 1 AS id_master, 1 AS id, NULL AS text15, 'ABCDE' AS text16
UNION ALL
SELECT id_master, t16.id, text15, text16 FROM t15 LEFT JOIN t16 ON t15.id = t16.id_master;


SELECT 1 AS id_master, 1 AS id, 'ABCDE' AS text15, 'ABCDE' AS text16
UNION
SELECT id_master, t16.id, text15, text16 FROM t15 LEFT JOIN t16 ON t15.id = t16.id_master;

SELECT 1 AS id_master, 1 AS id, 'ABCDE' AS text15, 'ABCDE' AS text16
UNION
SELECT id_master, t16.id, text15, text16 FROM t15 right join  t16 ON t15.id = t16.id_master;

SELECT 1 AS id_master, 1 AS id, 'ABCDE' AS text15, 'ABCDE' AS text16
UNION
SELECT id_master, t16.id, text15, text16 FROM t15 JOIN t16 ON t15.id = t16.id_master;

SELECT 1 AS id_master, 1 AS id, 'ABCDE' AS text15, 'ABCDE' AS text16
UNION ALL
SELECT id_master, t16.id, text15, text16 FROM t15 LEFT JOIN t16 ON t15.id = t16.id_master;

SELECT 1 AS id_master, 1 AS id, 'ABCDE' AS text15, 'ABCDE' AS text16
UNION ALL
SELECT id_master, t16.id, text15, text16 FROM t15 right JOIN t16 ON t15.id = t16.id_master;

SELECT 1 AS id_master, 1 AS id, 'ABCDE' AS text15, 'ABCDE' AS text16
UNION ALL
SELECT id_master, t16.id, text15, text16 FROM t15  JOIN t16 ON t15.id = t16.id_master;

drop table t15;
drop table t16;


drop table if exists t17;
create table t17 (
RID int(11) not null default '0',
IID int(11) not null default '0',
nada varchar(50)  not null,
NAME varchar(50) not null,
PHONE varchar(50) not null);

insert into t17 ( RID,IID,nada,NAME,PHONE) values
(1, 1, 'main', 'a', '111'),
(2, 1, 'main', 'b', '222'),
(3, 1, 'main', 'c', '333'),
(4, 1, 'main', 'd', '444'),
(5, 1, 'main', 'e', '555'),
(6, 2, 'main', 'c', '333'),
(7, 2, 'main', 'd', '454'),
(8, 2, 'main', 'e', '555'),
(9, 2, 'main', 'f', '666'),
(10, 2, 'main', 'g', '777');

select A.NAME, A.PHONE, B.NAME, B.PHONE from t17 A
left join t17 B on A.NAME = B.NAME and B.IID = 2 where A.IID = 1 and (A.PHONE <> B.PHONE or B.NAME is null)
union
select A.NAME, A.PHONE, B.NAME, B.PHONE from t17 B left join t17 A on B.NAME = A.NAME and A.IID = 1
where B.IID = 2 and (A.PHONE <> B.PHONE or A.NAME is null);

select A.NAME, A.PHONE, B.NAME, B.PHONE from t17 A
left join t17 B on A.NAME = B.NAME and B.IID = 2 where A.IID = 1 and (A.PHONE <> B.PHONE or B.NAME is null)
union all
select A.NAME, A.PHONE, B.NAME, B.PHONE from t17 B left join t17 A on B.NAME = A.NAME and A.IID = 1
where B.IID = 2 and (A.PHONE <> B.PHONE or A.NAME is null);

-- Rebind one plan. Keep the selected empty-input count and reject the other branch.
prepare branch_count from 'select * from (select 1 tag, count(*) n from t17 where rid < 0 union all select 2, count(*) from t17) u where tag = ?';
set @branch_tag = 1;
execute branch_count using @branch_tag;
set @branch_tag = null;
execute branch_count using @branch_tag;
set @branch_tag = 2;
execute branch_count using @branch_tag;
deallocate prepare branch_count;

-- Once a filter rejects the row, later parameter conversions never run.
prepare branch_filters from 'select * from (select 1 tag, 10 v, count(*) n from t17 union all select 2, 20, count(*) from t17) u where tag = ? and v = ?';
set @no_branch = 3;
set @bad_value = 'invalid';
execute branch_filters using @no_branch, @bad_value;
execute branch_filters using @bad_value, @no_branch;
set @value = 20;
execute branch_filters using @branch_tag, @value;
deallocate prepare branch_filters;

-- A result-independent rejection needs no reduction. A condition on
-- COUNT(*) still evaluates the input and must report the overflow.
create table branch_bits(b bit(64));
insert into branch_bits values (9223372036854775808);
begin;
insert into branch_bits values (9223372036854775808);
select sum(b) as total from branch_bits having false;
select avg(b) as total from branch_bits having null;
select sum(b) as total from branch_bits having count(*) < 0;
rollback;
select sum(b) as total from branch_bits;
drop table branch_bits;

-- Check the same branch in a reusable plan and in both write paths.
create table branch_src(b bigint, g int, u tinyint unsigned);
insert into branch_src values (9223372036854775807, 1, 255);
select sum(b+g) as total from branch_src having 0 in (1,3);
select sum(b+g) as total from branch_src having ifnull(0,0) = 1;
prepare guarded_join from 'select sum(b+g) as total from branch_src join t17 on t17.rid = branch_src.g having case when cast(? as signed) = 1 then true else false end';
set @guard = 0;
execute guarded_join using @guard;
set @guard = 1;
execute guarded_join using @guard;
set @guard = null;
execute guarded_join using @guard;
set @guard = 0;
execute guarded_join using @guard;
deallocate prepare guarded_join;
prepare branch_sum from 'select * from (select 1 tag, 1 n union all select 2, sum(b+g) from branch_src) u where tag = ? and n > 0';
set @branch_tag = 1;
execute branch_sum using @branch_tag;
set @branch_tag = null;
execute branch_sum using @branch_tag;
set @branch_tag = 2;
execute branch_sum using @branch_tag;
begin;
update branch_src set g = 0;
execute branch_sum using @branch_tag;
rollback;
execute branch_sum using @branch_tag;
set @branch_tag = 1;
execute branch_sum using @branch_tag;
deallocate prepare branch_sum;
-- Probe failures must respect an earlier row test on every execution.
prepare late_guard from 'select * from (select 2 tag, max(g) n from branch_src) v where n < 0 and tag = ?';
execute late_guard using @bad_value;
begin;
update branch_src set g = -1;
execute late_guard using @bad_value;
rollback;
deallocate prepare late_guard;
-- An inner aggregation can fail before the outer one starts. A cached
-- plan must reject the whole branch for 1, then evaluate it for 2.
prepare nested_sum from 'select * from (select 1 tag, 1 n union all select 2, sum(v) from (select sum(b+g) v from branch_src group by g) s) u where tag = ?';
execute nested_sum using @branch_tag;
set @branch_tag = 2;
execute nested_sum using @branch_tag;
deallocate prepare nested_sum;
create table branch_dst as select * from (select 1 tag, 1 n union all select 2, sum(b+g) from branch_src) u where tag = 1 and n > 0;
insert into branch_dst select * from (select 1 tag, 1 n union all select 2, sum(b+g) from branch_src join t17 on t17.rid = branch_src.g) u where abs(n) > 0 and tag = 1;
select * from branch_dst;
drop table branch_dst;
-- A rejected argument is not evaluated. An earlier HAVING conversion is.
select max(cast(u as bit(7))) as v from branch_src having false;
select max(cast(u as bit(7))) as v from branch_src having true;
select sum(cast(u as bit(8))) as total from branch_src having null;
select max(cast(u as double(3,1))) as v from branch_src having false;
select max(cast(u - 156 as double(3,1))) as v from branch_src having true;
select max(cast(u - 155 as double(3,1))) as v from branch_src having null;
select max(cast(u - 155 as double(3,1))) as v from branch_src having true;
select max(cast(u - 155 as double(3,1))) as v from branch_src having count(*) < 0;
select max(cast(cast(b as signed) as double(3,1))) as v from branch_src having false;
select max(cast(cast(b as signed) as double(3,1))) as v from branch_src having count(*) < 0;
select count(*) as n from branch_src having cast(max(b) as double(3,1)) > 0 and false;
select count(*) as n from branch_src having false and cast(max(b) as double(3,1)) > 0;
drop table branch_src;
drop table t17;
select * from (select 'tb1' as name, 1 as count union all select 'tb3' as name, 3 as count union all select 'tb2' as name, 2 as count) as u order by count;

-- issue #27108: a branch-local constant-false predicate must stay above a global aggregate
SELECT
    check_id,
    status,
    check_id <> 'excluded' AS should_block
FROM (
    SELECT
        'bronze' AS gate_name,
        'keep' AS check_id,
        CASE WHEN COUNT(*) > 0 THEN 'PASS' ELSE 'FAIL' END AS status
    FROM (SELECT 1 AS n) t

    UNION ALL

    SELECT
        'bronze',
        'excluded',
        CASE WHEN COUNT(*) >= 2 THEN 'PASS' ELSE 'FAIL' END
    FROM (SELECT 1 AS n) t
) v
WHERE status = 'FAIL'
  AND check_id <> 'excluded';
