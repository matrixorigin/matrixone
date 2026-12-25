-- JSON_TABLE: COLUMNS, NESTED PATH, FOR ORDINALITY, EXISTS PATH, ON EMPTY /
-- ON ERROR and lateral joins (#28036, P12-FLAT-01). Expected rows follow
-- MySQL 8.0.
drop database if exists table_func_json_table;
create database table_func_json_table;
use table_func_json_table;

-- #28036 original statement
select * from json_table('[{"a":1}]', '$[*]' columns(a int path '$.a')) as jt;

-- P12-FLAT-01: nested rows; the parent without "b" stays with NULL child columns (5 rows)
select * from json_table('[{"a":1,"b":[11,111]},{"a":2,"b":[22,222]},{"a":3}]', '$[*]' columns(a int path '$.a', nested path '$.b[*]' columns(b int path '$'))) as jt;
select * from json_table('[{"a":1,"b":[11,111]},{"a":2,"b":[]},{"a":3}]', '$[*]' columns(id for ordinality, a int path '$.a', nested path '$.b[*]' columns(cid for ordinality, b int path '$'))) as jt;

-- sibling and multi-level nested paths
select * from json_table('[{"a":1,"b":[1,2],"c":["x"]},{"a":2,"b":[],"c":[]},{"a":3,"b":[],"c":["y","z"]}]', '$[*]' columns(a int path '$.a', nested path '$.b[*]' columns(b int path '$'), nested path '$.c[*]' columns(rn for ordinality, c varchar(5) path '$'))) as jt;
select * from json_table('[{"id":1,"items":[{"n":"p","tags":["t1","t2"]},{"n":"q","tags":[]}]},{"id":2,"items":[]}]', '$[*]' columns(id int path '$.id', nested path '$.items[*]' columns(io for ordinality, n varchar(5) path '$.n', nested path '$.tags[*]' columns(t varchar(5) path '$', tord for ordinality)))) as jt;
select * from json_table('[{"x":[5,6]},{"x":[]}]', '$[*]' columns(nested path '$.x[*]' columns(a int path '$'))) as jt;

-- column types and conversions
select * from json_table('[{"v":3}]', '$[*]' columns(ti tinyint path '$.v', si smallint path '$.v', i int path '$.v', bi bigint path '$.v', iu int unsigned path '$.v', d decimal(10,3) path '$.v', f float path '$.v', db double path '$.v', b bool path '$.v')) as jt;
select * from json_table('[{"v":"héllo"}]', '$[*]' columns(c char(5) path '$.v', vc varchar(10) path '$.v', t text path '$.v', j json path '$.v', vcs varchar(10) character set utf8mb4 path '$.v')) as jt;
select * from json_table('[{"d":"2024-01-02","dt":"2024-01-02 03:04:05","t":"10:11:12","y":2024}]', '$[*]' columns(d date path '$.d', dt datetime path '$.dt', t time path '$.t', y year path '$.y')) as jt;
select * from json_table('[1,[2],{"k":3},"s",true,null]', '$[*]' columns(o for ordinality, t varchar(20) path '$', j json path '$', e int exists path '$.k')) as jt;
select * from json_table('[{"a":[1,2]}]', '$[*]' columns(j json path '$.a[*]', i int path '$.a[*]')) as jt;
select * from json_table('["abc",1.5,-2.5,true,false,null,[1],{"x":1},"12x",99999999999,"5"," 7","5.5"]', '$[*]' columns(o for ordinality, a int path '$')) as jt;
select * from json_table('[1.234,1.235,"1.239",12345.6,"+5",true]', '$[*]' columns(o for ordinality, d decimal(5,2) path '$')) as jt;
select * from json_table('[300,-1,"toolong","bad-date"]', '$[*]' columns(o for ordinality, ti tinyint path '$', u int unsigned path '$', s varchar(3) path '$', d date path '$')) as jt;

-- EXISTS PATH, ON EMPTY and ON ERROR
select * from json_table('[{"a":1},{},{"a":null}]', '$[*]' columns(e int exists path '$.a', s varchar(5) exists path '$.a')) as jt;
select * from json_table('[{"a":1},{}]', '$[*]' columns(a int path '$.a' default '7' on empty, s varchar(5) path '$.a' default '"x"' on empty, j json path '$.a' default '{"k":1}' on empty)) as jt;
select * from json_table('[{"a":"x"},{"a":[1]},{"a":2}]', '$[*]' columns(a int path '$.a' default '7' on error)) as jt;
select * from json_table('[{"a":"x"},{}]', '$[*]' columns(a int path '$.a' null on empty null on error)) as jt;
select * from json_table('[{"a":"x"},{}]', '$[*]' columns(a int path '$.a' default '4' on empty default '3' on error)) as jt;
select * from json_table('[1]', '$[*]' columns(a int path '$' error on empty error on error)) as jt;
select * from json_table('[1,"x"]', '$[*]' columns(a int path '$' error on error)) as jt;
select * from json_table('[{"a":{"x":1}}]', '$[*]' columns(a int path '$.a' error on error)) as jt;
select * from json_table('[300]', '$[*]' columns(a tinyint path '$' error on error)) as jt;
select * from json_table('[1e300]', '$[*]' columns(a int path '$' error on error)) as jt;
select * from json_table('[{}]', '$[*]' columns(a int path '$.a' error on empty)) as jt;
select * from json_table('[1]', '$[*]' columns(a int path '$' default 'x' on empty)) as jt;
select * from json_table('[1]', '$[*]' columns(a int path '$' default '"x"' on empty)) as jt;
select * from json_table('[1]', '$[*]' columns(a tinyint path '$' default '1000' on error)) as jt;
select * from json_table('[1]', '$[*]' columns(a int path '$' default '[1]' on empty)) as jt;

-- row paths and documents
select * from json_table('{"a":5}', '$' columns(a int path '$.a')) as jt;
select * from json_table('5', '$' columns(a int path '$')) as jt;
select * from json_table('{"x":{"a":1},"y":{"a":2}}', '$.*' columns(a int path '$.a')) as jt;
select * from json_table('[1,2,3]', '$[1 to 2]' columns(o for ordinality, a int path '$')) as jt;
select * from json_table('[1,2,3]', '$[last]' columns(a int path '$')) as jt;
select * from json_table('[]', '$[*]' columns(a int path '$')) as jt;
select * from json_table('[1]', '$.zz' columns(a int path '$')) as jt;
select * from json_table(null, '$[*]' columns(a int path '$')) as jt;
select * from json_table(cast('[1,2]' as json), '$[*]' columns(a int path '$')) as jt;
select * from json_table('[1,', '$[*]' columns(a int path '$')) as jt;
select * from json_table('[1]', '$[*' columns(a int path '$')) as jt;
select * from json_table('[{"x":1}]', '$[*]' columns(a int path '$.x', nested path '$.x' columns(a int path '$'))) as jt;
select * from json_table('[1]', '$[*]' columns(a int path '$'));

-- queries over JSON_TABLE
select a from json_table('[1,2,3]', '$[*]' columns(a int path '$')) as jt where a > 1 order by a;
select a, count(*) from json_table('[1,2,2]', '$[*]' columns(a int path '$')) as jt group by a order by a;
select count(*) from json_table('[{"a":1,"b":[11,111]},{"a":2,"b":[22,222]},{"a":3}]', '$[*]' columns(a int path '$.a', nested path '$.b[*]' columns(b int path '$'))) as jt;
with c as (select * from json_table('[1,2]', '$[*]' columns(a int path '$')) as jt) select s.a * 10 as x from (select a from c) s order by x;
select jt.a, jt2.b from json_table('[1,2]', '$[*]' columns(a int path '$')) as jt, json_table('[3]', '$[*]' columns(b int path '$')) as jt2 order by jt.a;

-- lateral joins with a base table
create table docs (id int primary key, doc json, txt varchar(255));
insert into docs values (1, '{"name":"a","items":[{"sku":"x","qty":2,"tags":["t1","t2"]},{"sku":"y","qty":1,"tags":[]}]}', '[1,2]'), (2, '{"name":"b","items":[]}', '[3]'), (3, null, '[]'), (4, '{"name":"d","items":[{"sku":"z","qty":5}]}', null);
select d.id, jt.* from docs d, json_table(d.doc, '$.items[*]' columns(rn for ordinality, sku varchar(5) path '$.sku', qty int path '$.qty', nested path '$.tags[*]' columns(tag varchar(5) path '$'))) as jt order by d.id, jt.rn, jt.tag;
select d.id, jt.v from docs d cross join json_table(d.txt, '$[*]' columns(v int path '$')) as jt where jt.v > 1 order by d.id, jt.v;
select d.id, jt.v from docs d join json_table(d.txt, '$[*]' columns(v int path '$')) as jt on jt.v = d.id order by d.id;
select d.id, jt.name from docs d left join json_table(d.doc, '$' columns(name varchar(5) path '$.name')) as jt on true order by d.id;
select d.id, count(*), max(jt.qty) from docs d, json_table(d.doc, '$.items[*]' columns(qty int path '$.qty')) as jt group by d.id order by d.id;
select d.id, jt.a from json_table('[1,2,9]', '$[*]' columns(a int path '$')) as jt join docs d on d.id = jt.a order by d.id;
select d.id, jt.a from docs d left join json_table('[1,2]', '$[*]' columns(a int path '$')) as jt on jt.a = d.id order by d.id;
select d.id, jt.v from docs d right join json_table(d.txt, '$[*]' columns(v int path '$')) as jt on true;

-- prepared statements with a bound document
prepare s1 from 'select * from json_table(?, ''$[*]'' columns(o for ordinality, a int path ''$.a'', nested path ''$.b[*]'' columns(b int path ''$''))) as jt';
set @doc = '[{"a":1,"b":[11,111]},{"a":2,"b":[22,222]},{"a":3}]';
execute s1 using @doc;
set @doc = '[{"a":9,"b":[]}]';
execute s1 using @doc;
deallocate prepare s1;
-- quotes inside a JSON string are data: nested VARCHAR keeps them, and INT rejects them
prepare s3 from 'select jt.o, hex(jt.v) from json_table(?, ''$[*]'' columns(o for ordinality, nested path ''$.items[*]'' columns(v varchar(10) path ''$''))) as jt';
set @doc = '[{"items":["\\"ABC\\"","ABC"]},{"items":[]}]';
execute s3 using @doc;
deallocate prepare s3;
select * from json_table('["\\"5\\"","5"]', '$[*]' columns(a int path '$' default '-1' on error)) as jt;
prepare s2 from 'select d.id, jt.v from docs d, json_table(d.txt, ''$[*]'' columns(v int path ''$'')) as jt where d.id = ? order by jt.v';
set @id = 1;
execute s2 using @id;
deallocate prepare s2;

-- views keep the COLUMNS clause
create view v1 as select * from json_table('[{"x":"a"},{"x":"b"}]', '$[*]' columns(rn for ordinality, x varchar(5) path '$.x')) as jt;
select * from v1;
drop view v1;

-- the new keywords stay usable as identifiers
create table path (path int, nested int, ordinality int, empty int, error int);
insert into path values (1, 2, 3, 4, 5);
select path, nested, ordinality, empty, error from path;
select empty('');
drop table path;

-- UNNEST keeps working
select * from unnest('[1,2]') as u;
select d.id, u.value from docs d cross apply unnest(d.doc, '$.items') u order by d.id, u.`index`;

-- A typed JSON_TABLE key must conflict with the same value from a literal.
create table jt_keys(id int primary key, k binary(4) unique);
insert into jt_keys values (1,'A');
insert ignore into jt_keys select 2,b from json_table('["A"]', '$[*]' columns(b binary(4) path '$')) as jt;
select id from jt_keys order by id;

drop database table_func_json_table;
