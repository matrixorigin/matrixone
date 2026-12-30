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
prepare p from 'select id from t where json_extract(doc,''$.a'')=? order by id';
set @v=1;
execute p using @v;
set @v='1';
execute p using @v;
set @v=1.5;
execute p using @v;
deallocate prepare p;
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
drop database json_numeric_comparison;
