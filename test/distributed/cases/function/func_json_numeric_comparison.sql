-- #35739. An implicit cast to BIGINT used to update rows 2 and 3 as well.
drop database if exists json_numeric_comparison;
create database json_numeric_comparison;
use json_numeric_comparison;
create table t(id int primary key, doc json, flag int default 0);
insert into t(id,doc) values (1,'{"a":1}'),(2,'{"a":1.5}'),(3,'{"a":"1"}');
update t set flag=1 where json_extract(doc,'$.a')=1;
select id,flag from t order by id;
insert into t(id,doc) values (4,'{"a":true}'),(5,'{"a":[1]}'),(6,'{"a":{}}'),(7,'{}'),(8,'{"a":null}'),(9,null);
select id from t where 1=doc->'$.a' order by id;
select id from t where doc->'$.a'>1 order by id;
select id from t where (doc->'$.a'=1) is null order by id;
select id from t where json_extract(doc,'$.a')<=>1 order by id;
select id from t where doc->'$.a'='1' order by id;
select id from t where '1'<=>doc->'$.a' order by id;
create view v_json_text as select id from t where doc->'$.a'='1';
select id from v_json_text order by id;
drop view v_json_text;
prepare p from 'select id from t where json_extract(doc,''$.a'')=? order by id';
set @v=1;
execute p using @v;
set @v='1';
execute p using @v;
set @v=1.5;
execute p using @v;
deallocate prepare p;

-- The last row shares only a 65535-character prefix. Compare the actual
-- matching IDs and join pairs, since truncation preserves both counts.
create table wide_strings(id int primary key, doc json, v longtext);
insert into wide_strings values (1,json_object('k',repeat('a',65535)),repeat('a',65535)),(2,json_object('k',concat(repeat('a',65535),'b')),concat(repeat('a',65535),'b')),(3,json_object('k',repeat('a',65535)),concat(repeat('a',65535),'b'));
select id from wide_strings where doc->'$.k'=v order by id;
select id from wide_strings where v=doc->'$.k' order by id;
select a.id as doc_id,b.id as peer_id from wide_strings a join wide_strings b on a.doc->'$.k'=b.v where a.id<=2 order by a.id,b.id;
prepare wide_p from 'select id from wide_strings where doc->''$.k''=? order by id';
set @v=concat(repeat('a',65535),'b');
execute wide_p using @v;
deallocate prepare wide_p;

create table n(k bigint);
insert into n values (1),(1),(2),(9007199254740993);
insert into t(id,doc) values (10,'{"a":9007199254740992}'),(11,'{"a":9007199254740993}');
select t.id,n.k from t join n on json_extract(t.doc,'$.a')=n.k order by t.id,n.k;
-- DOUBLE rounds 2^53+1 to 2^53. DECIMAL keeps both integer values distinct.
create table d(exact_value decimal(20,2), approximate_value double);
insert into d values (1.50,1.5),(9007199254740993,9007199254740992);
select t.id from t join d on t.doc->'$.a'=d.exact_value order by t.id;
select t.id from t join d on d.approximate_value=t.doc->'$.a' order by t.id;
begin;
delete from t where 1.5=doc->'$.a';
select id from t where id<=3 order by id;
rollback;
select id,flag from t where id<=3 order by id;

-- The exact DOUBLE 2^60 prints as 1152921504606847000. Check the IDs,
-- since a wrong-row UPDATE also reports two affected rows.
create table large_numbers(id int primary key, doc json, k bigint, hit int default 0);
insert into large_numbers(id,doc,k) values (1,'{"a":1152921504606846976.0}',1152921504606846976),(2,'{"a":1152921504606846976.0}',1152921504606847000),(3,'{"a":1152921504606846976}',1152921504606846976);
select id from large_numbers where doc->'$.a'=1152921504606846976 order by id;
select id from large_numbers where 1152921504606846975<doc->'$.a' and doc->'$.a'<1152921504606846977 order by id;
select id from large_numbers where 1152921504606847000=doc->'$.a' order by id;
select b.id from large_numbers a join large_numbers b on b.k=json_extract(a.doc,'$.a') where a.id=1 order by b.id;
update large_numbers set hit=1 where json_extract(doc,'$.a')=k;
select id from large_numbers where hit=1 order by id;
select id from large_numbers where doc->'$.a'=cast(1152921504606847000 as double) order by id;

-- ->> returns text. Only numeric peers request numeric comparison.
-- Preserve the FLOAT scale without rechecking the storage range or narrowing the JSON number.
create table scaled (id int primary key, j json, f float(8,2));
insert into scaled values (1,'{"x":-0.1}',-0.10),(2,'{"x":1000000}',999999.99),(3,'{"x":"1.2000000476837158"}',1.20),(4,'{"x":1.2}',1.20),(5,'{}',null);
select id from scaled where j->>'$.x' between f and f order by id;
select distinct a.id from scaled a join scaled b on a.j->>'$.x'=b.f order by a.id;
create table extracted(id int primary key, j json);
insert into extracted values (1,'{"a":1}'),(2,'{"a":1.5}'),(3,'{"a":128}'),(4,'{"a":"1"}');
select id from extracted where j->>'$.a'=1 order by id;
select id from extracted where j->'$.a'=1 order by id;
insert into extracted values (5,'{"a":"01"}'),(6,'{"a":"1.50"}'),(7,'{}'),(8,null),(9,'{"a":"x"}');
select count(*) as matches_found from extracted join n on j->>'$.a'=k;
show warnings;
create table offsets (k int, z int);
insert into offsets values (0,1),(2,-1),(1,null);
select count(*) as matches_found from extracted join offsets on j->>'$.a'=k+z;
show warnings;
-- Both conditions see the same pairs. Only a preceding guard can skip conversion.
update extracted join offsets on j->>'$.a'=k and id<=k set extracted.j=null;
select id from extracted where j is null order by id;
begin;
update extracted join offsets on id<=k and j->>'$.a'=k set extracted.j=null;
select id from extracted where j is null order by id;
rollback;
-- An independent hash key defines the candidate pairs before conversion.
begin;
update extracted join offsets on j->>'$.a'=k and id=k+4 set extracted.j=null;
select id from extracted where j is null order by id;
rollback;
-- A residual must overflow only when the row matches the equality.
insert into offsets values (1,2),(9,2147483647);
select id from extracted join offsets on j->>'$.a'=k and id>z+1 where id in (1,4) order by id;
-- Exclude the overflow row by a second key or by filtering the nullable input.
begin;
insert into extracted values (10,'{"a":1,"b":1}'),(11,'{"a":9,"b":0}');
select count(*) as matches_found from extracted join offsets on j->>'$.a'=k and j->>'$.b'=k and id>z+1 where id>=10;
select count(*) as matches_found from offsets left join extracted on j->>'$.a'=k and id>z+1 and j->>'$.b'>0 where id is null;
select count(*) as matches_found from offsets left join extracted on j->>'$.a'=k and id>z+1 where j->>'$.b'>0;
rollback;
update offsets set k=1 where k=9;
select id from extracted join offsets on j->>'$.a'=k and id>z+1 where id in (1,4) order by id;
select id from extracted where 1<json_unquote(json_extract(j,'$.a')) order by id;
select id from extracted where (j->>'$.a'=1) is null order by id;
prepare txt from 'select id from extracted where j->>''$.a'' <=> ? order by id';
set @v=1;
execute txt using @v;
set @v='1';
execute txt using @v;
set @v=cast(1.50 as decimal(6,2));
execute txt using @v;
set @v=null;
execute txt using @v;
deallocate prepare txt;
select id from extracted where j->>'$.a' between 1 and 2 order by id;
prepare rng from 'select id from extracted where j->>''$.a'' between ? and ? order by id';
set @v=1;
select id from extracted where id<=8 and j->>'$.a'=@v order by id;
select id from extracted where id<=8 and @v<=j->>'$.a' order by id;
execute rng using @v,@v;
set @v='1';
select id from extracted where id<=8 and j->>'$.a'=@v order by id;
select id from extracted where id<=8 and @v<=j->>'$.a' order by id;
execute rng using @v,@v;
set @v=1;
execute rng using @v,@v;
deallocate prepare rng;
insert into extracted values (10,'{"a":"9007199254740992"}'),(11,'{"a":"9007199254740993"}');
select id from extracted where j->>'$.a' between 9007199254740992 and 9007199254740992 order by id;
select id from extracted where j->>'$.a' not between 9007199254740992 and 9007199254740992 order by id;
select id from extracted where not (j->>'$.a' between 9007199254740992 and 9007199254740992) order by id;
create table endpoints(id int primary key, f float, j json);
insert into endpoints values (1,16777216,'{"lo":"16777217","hi":"16777220"}'),(2,16777216,'{"lo":"16777216","hi":"16777216"}'),(3,16777216,'{"lo":"16777217"}'),(4,16777216,'{"lo":"1"}'),(5,16777216,'{"hi":"16777215.75"}'),(6,1,'{"lo":"01","hi":"01"}'),(7,1,'{"lo":"1","hi":"1"}');
select id from endpoints where f between j->>'$.lo' and j->>'$.hi' order by id;
select id from endpoints where f not between j->>'$.lo' and j->>'$.hi' order by id;
select id from endpoints where not (f between j->>'$.lo' and j->>'$.hi') order by id;
select id from endpoints where (f between j->>'$.lo' and j->>'$.hi') is null order by id;
prepare subject_rng from 'select id from endpoints where id>=6 and ? between j->>''$.lo'' and j->>''$.hi'' order by id';
set @v=1;
execute subject_rng using @v;
set @v='1';
execute subject_rng using @v;
set @v=1;
execute subject_rng using @v;
deallocate prepare subject_rng;
create table binary_bounds(id int primary key, f float, j json, v varbinary(8));
insert into binary_bounds values (1,1,'{"a":"1.00000001"}','2'),(2,1,'{"a":"0.99999999"}','0'),(3,1,'{"a":"1"}','1');
select id from binary_bounds where f between j->>'$.a' and v order by id;
select id from binary_bounds where f not between v and j->>'$.a' order by id;
select json_unquote(json_extract('{"a":"x"}','$.a'))=id as matched from binary_bounds order by id;
show warnings;
create table mixed_bounds(id int primary key, i bigint, lo bit(1), flag bool, e enum('a','b'), j json);
insert into mixed_bounds values (1,9007199254740991,1,true,'a','{"x":"9007199254740992"}'),(2,9007199254740992,1,true,'a','{"x":"9007199254740992"}'),(3,9007199254740993,1,true,'a','{"x":"9007199254740992"}'),(4,9007199254740994,1,true,'a','{"x":"9007199254740992"}'),(5,1,null,true,'a','{"x":"1.5"}'),(6,2,1,true,'a','{}'),(7,0,1,true,'a','{}');
select id from mixed_bounds where i between lo and j->>'$.x' order by id;
select id from mixed_bounds where i not between lo and j->>'$.x' order by id;
select id from mixed_bounds where not (i between lo and j->>'$.x') order by id;
select id from mixed_bounds where (i between lo and j->>'$.x') is null order by id;
select id from mixed_bounds where i between flag and j->>'$.x' and i between e and j->>'$.x' order by id;
select id from mixed_bounds where '9007199254740993' between lo and j->>'$.x' order by id;
prepare bit_rng from 'select id from mixed_bounds where ? between lo and j->>''$.x'' order by id';
set @v='9007199254740993';
execute bit_rng using @v;
set @v=9007199254740993;
execute bit_rng using @v;
deallocate prepare bit_rng;
-- The ENUM ordinal and SET bitmap differ from their displayed numbers.
create table members_j(id int, e enum('10','2'), s set('10','2'), j json, hit int default 0);
insert into members_j(id,e,s,j) values (1,'10','10','{"x":"1.0"}'),(2,'2','10,2','{"x":"3"}'),(3,'10','2','{"x":"2"}');
update members_j set hit=1 where e between j->>'$.x' and 2;
select id from members_j where hit=1 order by id;
select id from members_j where s between 1 and j->>'$.x' order by id;
select id from members_j where j->>'$.x' not between 1 and e order by id;
drop database json_numeric_comparison;
