drop account if exists decimal_author;
drop account if exists decimal_reader;
create account decimal_author admin_name 'admin' identified by '111';
create account decimal_reader admin_name 'admin' identified by '111';

-- @session:id=1&user=decimal_author:admin&password=111
create database src;
use src;
set div_precision_increment = 4;
create table amounts(id int primary key, c decimal(10,2), d decimal(10,2), cutoff decimal(16,6));
insert into amounts values (1,1,3,0.333333), (2,2,3,0.666667), (3,3,3,1);
create table limits(id int primary key, cutoff decimal(16,6));
insert into limits select id, cutoff from amounts;
select id, c/d as ratio from amounts order by id;
select id from amounts where c/d = cutoff order by id;
select id from amounts where c/d > cutoff order by id;
select id from amounts where c/d < cutoff order by id;
select a.id from amounts a join limits b on a.id = b.id and a.c/a.d = b.cutoff order by a.id;
select a.id from amounts a join limits b on a.id = b.id and a.c/a.d > b.cutoff order by a.id;
select a.id from amounts a join limits b on a.id = b.id and a.c/a.d < b.cutoff order by a.id;

create publication bad_where database src query
    (select id from amounts where c/d = cutoff) account decimal_reader;
create publication bad_on database src query
    (select a.id from amounts a join limits b on a.id = b.id and a.c/a.d = b.cutoff) account decimal_reader;
create publication bad_nested database src query
    (select id from amounts where (c/d + 0) > cutoff) account decimal_reader;

-- 核对普通查询的负商，并在发布注册时拒绝不兼容的整数 DIV。
create table t(id int primary key, n tinyint unsigned, d tinyint);
insert into t values (1,8,-2);
select n div d as q from t;
create publication bad_div_projection database src query
    (select n div d as q from t) account decimal_reader;
create publication bad_div_where database src query
    (select id from t where (n div d + 1) < 0) account decimal_reader;
create publication bad_div_on database src query
    (select t.id from t join limits l on t.id = l.id and (t.n div t.d + 1) < 0) account decimal_reader;

-- 有符号 BIGINT 除以较窄整数时，普通查询经浮点转换会丢失低位。
create table wide_div(n bigint, d tinyint, wide_d bigint);
insert into wide_div values (9007199254740993,1,1);
select n div d as narrow_q, n div wide_d as wide_q from wide_div;
create publication bad_div_wide database src query
    (select n div d as q from wide_div) account decimal_reader;
show publications;

-- 比较反向混合符号和同宽 BIGINT 的发布方与订阅方结果。
insert into t values (2,2,-7), (3,2,null), (4,null,-7), (5,0,-7), (6,8,2);
select id, d div n as q from t order by id;
create publication reverse_div database src query
    (select id, d div n as q from t) account decimal_reader;
create publication exact_div database src query
    (select n div wide_d as wide_q from wide_div) account decimal_reader;

-- 保存发布方普通 SELECT 算出的商，再比较两租户看到的完整行集。
create table ratios(id int primary key, ratio decimal(18,8), cutoff decimal(16,6));
insert into ratios select id, c/d, cutoff from amounts;
create publication by_where database src query
    (select id from ratios where ratio = cutoff) account decimal_reader;
create publication by_join database src query
    (select a.id from ratios a join limits b on a.id = b.id and a.ratio = b.cutoff) account decimal_reader;
-- @session

-- @session:id=2&user=decimal_reader:admin&password=111
set div_precision_increment = 12;
create database sub_w from decimal_author publication by_where;
create database sub_j from decimal_author publication by_join;
select id from sub_w.by_where order by id;
select id from sub_j.by_join order by id;
create database sub_reverse_div from decimal_author publication reverse_div;
select id, q from sub_reverse_div.reverse_div order by id;
create database sub_exact_div from decimal_author publication exact_div;
select wide_q from sub_exact_div.exact_div;
drop database sub_exact_div;
drop database sub_reverse_div;
drop database sub_w;
drop database sub_j;
-- @session

drop account decimal_reader;
drop account decimal_author;
