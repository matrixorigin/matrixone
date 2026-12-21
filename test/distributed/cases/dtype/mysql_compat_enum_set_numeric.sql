-- MySQL uses ENUM ordinals and SET bitmaps in numeric operand contracts,
-- while retaining their labels in string operand contracts.
drop table if exists mysql_compat_enum_set_numeric;
create table mysql_compat_enum_set_numeric (
    e enum('a', 'b', ''),
    s set('x', 'y', 'z'),
    i int
);
insert into mysql_compat_enum_set_numeric values ('a', 'x', 1), ('b', 'x,y', 2);

select cast(e as signed), abs(e), e = i, e between 1 and 2, e in (i), e = +1,
       length(e), e = 'a'
from mysql_compat_enum_set_numeric order by i;

select cast(s as signed), abs(s), s = i, s between 1 and 2, s in (i), s = +1,
       length(s), s = 'x'
from mysql_compat_enum_set_numeric order by i;

select e in (select i from mysql_compat_enum_set_numeric),
       e not in (select i from mysql_compat_enum_set_numeric),
       e = any (select i from mysql_compat_enum_set_numeric),
       s in (select i from mysql_compat_enum_set_numeric),
       s not in (select i from mysql_compat_enum_set_numeric)
from mysql_compat_enum_set_numeric order by i;

-- Numeric left operands and row constructors also use subquery ordinals/bitmaps.
select i in (select e from mysql_compat_enum_set_numeric),
       i = any (select e from mysql_compat_enum_set_numeric),
       i in (select s from mysql_compat_enum_set_numeric),
       (e, i) in (select i, i from mysql_compat_enum_set_numeric),
       (e, i) not in (select i, i from mysql_compat_enum_set_numeric),
       (e, i) = any (select i, i from mysql_compat_enum_set_numeric)
from mysql_compat_enum_set_numeric order by i;

-- String-typed subqueries retain label comparison semantics.
select e in (select cast(i as char) from mysql_compat_enum_set_numeric),
       s in (select cast(i as char) from mysql_compat_enum_set_numeric)
from mysql_compat_enum_set_numeric order by i;

drop table mysql_compat_enum_set_numeric;

-- SUM/AVG consume stored ordinals/bitmaps before aggregate DISTINCT, not labels.
drop table if exists special_numeric_agg;
create table special_numeric_agg (id int primary key, g int,
    e enum('red', 'green', 'blue'), s set('a', 'b', 'c'));
insert into special_numeric_agg values
    (1, 1, 'red', 'a'), (2, 1, 'red', 'a'), (3, 1, 'green', 'a,b'),
    (4, 2, 'blue', 'c'), (5, 2, null, null);
-- ENUM/SET aggregates expose DOUBLE to clients, matching MySQL (#30174).
-- @metacmp(true)
select sum(e) as se, avg(e) as ae, sum(s) as ss, avg(s) as avs from special_numeric_agg;
-- String results make the tiny-addend regression exact even with tolerant numeric comparison.
select cast(sum(e) + cast('0.000000000000000001' as decimal(20,18)) as char) as se,
       cast(avg(e) + cast('0.000000000000000001' as decimal(20,18)) as char) as ae,
       cast(sum(s) + cast('0.000000000000000001' as decimal(20,18)) as char) as ss,
       cast(avg(s) + cast('0.000000000000000001' as decimal(20,18)) as char) as avs
from special_numeric_agg;
-- Explicit exact operands retain DECIMAL precision.
select cast(sum(cast(e as unsigned)) + cast('0.000000000000000001' as decimal(20,18)) as char) as se,
       cast(avg(cast(e as decimal(20,0))) + cast('0.000000000000000001' as decimal(20,18)) as char) as ae,
       cast(sum(cast(s as unsigned)) + cast('0.000000000000000001' as decimal(20,18)) as char) as ss,
       cast(avg(cast(s as decimal(20,0))) + cast('0.000000000000000001' as decimal(20,18)) as char) as avs
from special_numeric_agg;
-- @metacmp(true)
select id, sum(e) over () as se, avg(e) over () as ae,
       sum(s) over () as ss, avg(s) over () as avs from special_numeric_agg order by id;
drop table if exists special_numeric_results;
create table special_numeric_results as
select sum(e) as se, avg(e) as ae, sum(s) as ss, avg(s) as avs from special_numeric_agg;
select column_name, data_type from information_schema.columns
where table_schema = database() and table_name = 'special_numeric_results' order by ordinal_position;
drop table special_numeric_results;
prepare special_numeric_domain from 'select sum(e) as se, avg(e) as ae, sum(s) as ss, avg(s) as avs from special_numeric_agg where g <= ?';
set @special_numeric_g = 1;
-- @metacmp(true)
execute special_numeric_domain using @special_numeric_g;
set @special_numeric_g = 2;
-- @metacmp(true)
execute special_numeric_domain using @special_numeric_g;
set @special_numeric_g = 0;
-- @metacmp(true)
execute special_numeric_domain using @special_numeric_g;
deallocate prepare special_numeric_domain;
select sum(distinct e) as se, cast(avg(distinct e) as decimal(12,4)) as ae,
       sum(distinct s) as ss, cast(avg(distinct s) as decimal(12,4)) as avs from special_numeric_agg;
select g, sum(e) as se, cast(avg(e) as decimal(12,4)) as ae, sum(s) as ss, cast(avg(s) as decimal(12,4)) as avs
from special_numeric_agg group by g order by g;
select sum(e + 0) as se, avg(e + 0) as ae, sum(s + 0) as ss, avg(s + 0) as avs from special_numeric_agg;
select sum(e) as se, avg(e) as ae, sum(s) as ss, avg(s) as avs
from (select e, s from special_numeric_agg) d;
select sum(e) as se, avg(e) as ae, sum(s) as ss, avg(s) as avs from special_numeric_agg where id = 5;
select sum(e) as se, avg(e) as ae, sum(s) as ss, avg(s) as avs from special_numeric_agg where id < 0;
drop table special_numeric_agg;

-- Numeric-looking labels and empty labels must not replace numeric identity.
drop table if exists special_numeric_empty;
create table special_numeric_empty (id int primary key, e enum('', '99'), s set('', '99'));
insert into special_numeric_empty values (1, 1, 1), (2, 2, 0), (3, null, null);
select sum(e) as se, avg(e) as ae, sum(s) as ss, avg(s) as avs,
       sum(distinct s) as ds, avg(distinct s) as da from special_numeric_empty;
select sum(s) as ss, avg(s) as avs from (select s from special_numeric_empty) d;
select sum(s) as ss, avg(s) as avs from (select distinct s from special_numeric_empty) d;
select sum(s) as ss, avg(s) as avs from (select s from special_numeric_empty limit 3) d;
insert into special_numeric_empty values (4, 2, 2);
-- A numeric CAST reads only its direct ENUM/SET operand as storage (#35439).
-- Both labels are '99' on row 4, while the ordinal and bitmap are 2.
select id, cast((e) as unsigned) as ord_e, cast(concat(e, '0') as unsigned) as label_e,
       cast(cast(e as char) as signed) as char_e, cast(ifnull(e, '1') as unsigned) as fallback_e,
       cast(s as unsigned) as bits_s, cast(concat(s, '0') as unsigned) as label_s
from special_numeric_empty where id >= 3 order by id;
select cast(if(id = 4, e, 1) as double) as real_e, cast(if(id = 4, e, 1) as decimal(10,0)) as decimal_e,
       cast(if(id = 4, e, 1) as unsigned) as int_e, cast(ifnull(e, '1') as decimal(10,0)) as fallback_e
from special_numeric_empty where id = 4;
-- YEAR consumes storage. IF resolves its branches according to the numeric consumer.
select id, cast(cast(e as year) as unsigned) as year_e, cast(cast(s as year) as unsigned) as year_s,
       cast(if(id = 4, s, date('2020-01-02')) as signed) as label_or_date,
       cast(ifnull(e, date('2020-01-02')) as signed) as fallback_date
from special_numeric_empty where id >= 2 order by id;
select id, cast(cast(e as year) as unsigned) as year_e, cast(cast(s as year) as unsigned) as year_s,
       cast(cast(cast(s as char) as year) as unsigned) as label_year
from (select id, e, s from special_numeric_empty order by id limit 4) d where id = 4;
select id, cast(if(id = 4, e, null) as double) as nullable_e, cast(if(id = 4, e, '1') as decimal(10,0)) as ordinal_e,
       cast(if(id = 4, s, date('2020-01-02')) as decimal(10,0)) as bits_or_date,
       cast(mod(if(id = 4, e, 1), 5) as signed) as remainder_e
from special_numeric_empty where id >= 3 order by id;
select cast(e + concat(e, '0') as unsigned) as mixed_sum, cast(lpad('1', e, '7') as unsigned) as padded,
       cast(concat(mod(s, s), '0') as unsigned) as nested_mod
from special_numeric_empty where id = 4;
-- Each numeric argument keeps its own ordinal or bitmap.
select cast(format(e, 0) as unsigned) as formatted, cast(sec_to_time(e) as unsigned) as seconds_e,
       cast(maketime(0, 0, s) as unsigned) as seconds_s, day(date_add('2020-01-01', interval e day)) as day_e
from special_numeric_empty where id = 4;
prepare enum_label_cast from 'select cast(concat(e, ?) as unsigned) as n from special_numeric_empty where id = 4';
set @enum_label_suffix = '0';
execute enum_label_cast using @enum_label_suffix;
deallocate prepare enum_label_cast;
-- Graph properties use the same binding as their base columns.
drop property graph if exists enum_label_graph;
create property graph enum_label_graph vertex tables (special_numeric_empty as v key (id) label item properties (id, e));
select * from graph_table(enum_label_graph match (v is item where v.id = 4)
       columns (cast(v.e as unsigned) as ord_e, cast(concat(v.e, '0') as unsigned) as label_e));
drop property graph enum_label_graph;
select id, cast(s as decimal(10,2)) as decimal_bitmap, cast(s as double) as double_bitmap
from (select id, s from special_numeric_empty) d order by id;
select id, cast(s as decimal(10,2)) as decimal_bitmap, cast(s as double) as double_bitmap
from (select id, s from special_numeric_empty order by id limit 4) d order by id;
delete from special_numeric_empty where id = 4;
drop view if exists special_numeric_view;
create view special_numeric_view as select e, s from special_numeric_empty;
select column_name, data_type from information_schema.columns
where table_schema = database() and table_name = 'special_numeric_view' order by ordinal_position;
select sum(e) as se, avg(e) as ae, sum(s) as ss, avg(s) as avs from special_numeric_view;
drop table if exists special_numeric_text;
create table special_numeric_text as select cast(e as char) as e, cast(s as char) as s from special_numeric_empty;
select column_name, data_type from information_schema.columns
where table_schema = database() and table_name = 'special_numeric_text' order by ordinal_position;
select concat('[', e, ']') as e, concat('[', s, ']') as s from special_numeric_text order by e, s;
select sum(s) from special_numeric_text;
drop table special_numeric_text;
drop view special_numeric_view;
insert ignore into special_numeric_empty values (4, 0, null);
select sum(e) as se, avg(e) as ae from (select e from special_numeric_empty) d;
drop table special_numeric_empty;

-- A single empty member retains ENUM/SET identity, distinct from NULL and uint64.
drop table if exists special_single_empty;
create table special_single_empty (id int primary key, e enum('') default '', s set('') default '', u bigint unsigned);
insert into special_single_empty values (1, '', '', 2), (2, 1, 1, 18446744073709551615), (3, null, null, null);
select id, concat('[',e,']') as label, e+0 as ordinal, concat('[',s,']') as members, s+0 as bitmap,
       find_in_set('',s) as empty_member_position, u, e is null, s is null
from special_single_empty order by id;
insert ignore into special_single_empty values (4, 'bad', 'bad', 4), (5, 65537, 3, 5), (6, -1, -1, 6);
select id, e+0 as ordinal, s+0 as bitmap from special_single_empty order by id;
-- Failed statements must not partially write or poison subsequent assignments.
insert into special_single_empty values (7, 1, 1, 7), (8, 2, 1, 8);
update special_single_empty set s=2 where id=3;
select id, e+0 as ordinal, s+0 as bitmap from special_single_empty order by id;
update special_single_empty set e='',s='' where id=3;
insert into special_single_empty (id,u) values (9,9);
select id,e+0 as ordinal,s+0 as bitmap from special_single_empty where id in (3,9) order by id;
show create table special_single_empty;
show columns from special_single_empty;
select column_name,data_type,column_type from information_schema.columns
where table_schema=database() and table_name='special_single_empty' order by ordinal_position;
-- Transparent views and same-domain copies retain ordinal zero and bitmap one.
create view special_single_empty_view as select id,e,s,u from special_single_empty;
select id,e+0 as ordinal,s+0 as bitmap from special_single_empty_view order by id;
create table special_single_empty_copy like special_single_empty;
insert into special_single_empty_copy select * from special_single_empty;
select id,e+0 as ordinal,s+0 as bitmap from special_single_empty_copy order by id;
create table special_single_empty_clone clone special_single_empty;
select id,e+0 as ordinal,s+0 as bitmap from special_single_empty_clone order by id;
-- DISTINCT keeps the error ordinal and the declared empty member as two rows.
-- A duplicate target key must roll back the whole statement.
insert into special_single_empty_copy(id,e,s,u) select 12,e,0,12 from (select distinct e from special_single_empty where id in (1,4)) d;
insert into special_single_empty_copy(id,e,s,u) select 20+(e+0),e,0,20+(e+0) from (select distinct e from special_single_empty where id in (1,4)) d;
-- Transparent forwarding preserves ordinals; explicit strings keep display semantics.
insert into special_single_empty_copy(id,e,s,u) select 13,e,0,13 from special_single_empty where id=1 union select 13,e,0,13 from special_single_empty where id=4;
insert into special_single_empty_copy(id,e) select 14,e from special_single_empty where id in (1,4) group by 2;
insert into special_single_empty_copy(id,e) select 15,(e) from (select e from special_single_empty where id=4) d;
insert into special_single_empty_copy(id,e) select 16,cast(e as char) from special_single_empty where id=4;
insert into special_single_empty_copy(id,e) with d as (select e from special_single_empty where id=4) select 17,e from d;
select id,e+0 as ordinal from special_single_empty_copy where id>=12 order by id;
-- Prepared parameters reuse the same domain for strings, ordinals, and NULL.
prepare single_empty_insert from 'insert into special_single_empty_copy values (?, ?, ?, ?)';
set @empty_id=10,@empty_label='',@empty_bitmap=1,@empty_unsigned=10;
execute single_empty_insert using @empty_id,@empty_label,@empty_bitmap,@empty_unsigned;
set @empty_id=11,@empty_label=null,@empty_bitmap=null;
execute single_empty_insert using @empty_id,@empty_label,@empty_bitmap,@empty_unsigned;
deallocate prepare single_empty_insert;
select id,e+0 as ordinal,s+0 as bitmap from special_single_empty_copy where id>=10 order by id;
create table special_single_empty_load like special_single_empty;
load data inline format='csv', data='1,,,1\n2,1,1,2\n' into table special_single_empty_load fields terminated by ',';
select id,e+0 as ordinal,s+0 as bitmap from special_single_empty_load order by id;
truncate table special_single_empty_load;
load data inline format='jsonline', data='{"id":1,"e":"","s":"","u":1}\n{"id":2,"e":null,"s":null,"u":2}\n', jsontype='object' into table special_single_empty_load;
select id,e+0 as ordinal,s+0 as bitmap from special_single_empty_load order by id;
drop table special_single_empty_load;
drop table special_single_empty_clone;
drop table special_single_empty_copy;
drop view special_single_empty_view;
drop table special_single_empty;

-- Mixed IN lists compare numeric candidates to the bitmap and strings to labels.
drop database if exists mixed_set_in;
create database mixed_set_in;
use mixed_set_in;
create table set_candidate (id int primary key, s set('Red','green','blue') collate utf8mb4_general_ci null, e enum('Red','green'), key idx_s(s));
insert into set_candidate values (1,1,1),(2,3,2),(3,2,2),(4,null,null),(5,0,1);

select id from set_candidate where s+0=1 or s='Red,green' order by id;
select id from set_candidate where not (s+0=1 or s='Red,green') order by id;
select id from set_candidate where s in (1,'Red,green') order by id;
select id from set_candidate where s not in (1,'Red,green') order by id;
select id from set_candidate force index (idx_s) where s in ('Red,green',1) order by id;
select id from set_candidate force index (idx_s) where s not in ('Red,green',1) order by id;

select id from set_candidate where s in (1,3) order by id;
select id from set_candidate where s in ('Red','Red,green') order by id;
select id from set_candidate where e in (2,'Red') order by id;
select id from set_candidate where s in (1,'Red,green',null) order by id;
select id from set_candidate where s not in (1,'Red,green',null) order by id;

prepare mixed_set_in_stmt from 'select id from set_candidate where s in (?,?) order by id';
prepare mixed_set_not_in_stmt from 'select id from set_candidate where s not in (?,?) order by id';
set @mixed_set_num=1,@mixed_set_text='Red,green';
execute mixed_set_in_stmt using @mixed_set_num,@mixed_set_text;
execute mixed_set_not_in_stmt using @mixed_set_num,@mixed_set_text;
deallocate prepare mixed_set_in_stmt;
deallocate prepare mixed_set_not_in_stmt;

-- Boolean candidates use the bitmap; both predicate forms preserve SQL NULL.
select id, cast(s in (true,'Red,green') as signed) as matched, cast(s not in ('Red,green',true) as signed) as missed from set_candidate order by id;

-- Explicit display conversions keep their own member definition and NULL inputs.
create table explicit_set_display (id int primary key, members varchar(20), bitmap bigint unsigned);
insert into explicit_set_display values (1,null,1),(2,'7',1),(3,'1',1),(4,'x',1),(5,'1',null);
select id, cast(cast_index_to_set_value(members,bitmap) in (1,'x') as signed) as matched, cast(cast_index_to_set_value(members,bitmap) not in ('x',1) as signed) as missed from explicit_set_display order by id;
select id, cast(cast_index_to_set_value(members,bitmap) in ('x',true) as signed) as matched, cast(cast_index_to_set_value(members,bitmap) not in (true,'x') as signed) as missed from explicit_set_display order by id;
prepare explicit_set_display_stmt from 'select id, cast(cast_index_to_set_value(members,bitmap) in (?,?) as signed) as matched, cast(cast_index_to_set_value(members,bitmap) not in (?,?) as signed) as missed from explicit_set_display order by id';
set @explicit_set_label='x';
execute explicit_set_display_stmt using @mixed_set_num,@explicit_set_label,@explicit_set_label,@mixed_set_num;
deallocate prepare explicit_set_display_stmt;

-- Grouped predicates use the same bitmap and label domains as direct predicates.
create table grouped_set_candidate (id int primary key, s set('','x') null);
insert into grouped_set_candidate values (1,0),(2,1),(3,2),(4,null);
select id, cast(s in (1,'x') as signed) as matched, cast(s not in ('x',1) as signed) as missed from grouped_set_candidate order by id;
select min(id) as id, cast(s in (1,'x') as signed) as matched, cast(s not in ('x',1) as signed) as missed from grouped_set_candidate group by s order by id;
-- Transparent projections preserve bitmaps; a string cast uses the rendered label.
select id, cast(s in (1,'x') as signed) as matched, cast(s not in ('x',1) as signed) as missed from (select id,s from grouped_set_candidate) d order by id;
-- Ordered/limited output uses the same canonical bitmap as scalar comparison.
select id, cast(s in (1,'x') as signed) as matched, cast(s=1 or s='x' as signed) as scalar_match, cast(s not in ('x',1) as signed) as missed, cast(s<>'x' and s<>1 as signed) as scalar_miss from (select id,s from grouped_set_candidate order by id limit 4) d order by id;
select id, cast(s in (1,'x') as signed) as matched, cast(s not in ('x',1) as signed) as missed from (select id,cast(s as char) as s from grouped_set_candidate) d order by id;
-- UNION ALL retains ordering metadata but exposes strings to mixed predicates.
select id, cast(s in (1,'x') as signed) as matched, cast(cast(s as char) in (1,'x') as signed) as text_match, cast(s not in ('x',1) as signed) as missed, cast(cast(s as char) not in ('x',1) as signed) as text_miss from (select id,s from grouped_set_candidate where id<=2 union all select id,s from grouped_set_candidate where id>2) d order by id;
drop database mixed_set_in;
