drop database if exists update_json_count;
create database update_json_count;
use update_json_count;
create table t(id int primary key, j json, n int);
insert into t values (1,'1',0),(2,'{"a":1}',0),(3,'[1]',0),(4,null,0);
-- Connector/J sets CLIENT_FOUND_ROWS. Check matched counts here, including
-- no-ops. TestUpdateJSONStoredEquality checks the separate change weight.
set session mo_update_changed_rows=1;
update t set j='{"a":1.0}' where id=2;
select row_count() as matched;
select json_type(json_extract(j,'$.a')) as kind from t where id=2;
update t set j='{"a":1.00}' where id=2;
select row_count() as matched;
update t set j='{"a":1}' where id=2;
select row_count() as matched;
update t set j=case id when 1 then '1.0' when 3 then '[1.0]' else null end, n=if(id=3,1,n) where id in (1,3,4);
select row_count() as matched;
select json_type(j) as kind from t where id=1;
select json_type(json_extract(j,'$[0]')) as kind from t where id=3;
start transaction;
update t set j='null' where id=4;
select row_count() as matched;
rollback;
select j is null as was_null from t where id=4;
select cast('1' as json) <=> cast('1.0' as json) as sql_equal;
set session mo_update_changed_rows=0;
update t set j='1.0' where id=1;
select row_count() as matched;
drop database update_json_count;
