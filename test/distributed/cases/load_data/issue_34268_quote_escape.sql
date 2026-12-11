drop database if exists issue_34268;
create database issue_34268;
use issue_34268;
set @saved_sql_mode = @@session.sql_mode;
set session sql_mode = 'STRICT_TRANS_TABLES';
create table imported(id int primary key, data json);
create table expected like imported;
insert into expected values (1, '{"id":1,"label":"ordinary"}'),(2,NULL),(3,'{"body":"逗号, \\"quote\\" \\\\path\\nnext"}'),(4,'null'),(5,'{"body":"two \\"\\" quotes"}');

load data infile '$resources/load_data/issue_34268_quote_escape.csv' into table imported fields terminated by ',' enclosed by '"' escaped by '"' lines terminated by '\n' (id,@body) set data=nullif(@body,'');
select count(*) as rows_loaded, count(*)-count(imported.data) as sql_nulls, count(case when cast(imported.data as varchar) <=> cast(expected.data as varchar) then 1 end) as matches from imported join expected using(id);
truncate table imported;
load data local infile '$resources/load_data/issue_34268_quote_escape.csv' into table imported fields terminated by ',' enclosed by '"' escaped by '"' lines terminated by '\n' (id,@body) set data=nullif(@body,'');
select count(*) as rows_loaded, count(*)-count(imported.data) as sql_nulls, count(case when cast(imported.data as varchar) <=> cast(expected.data as varchar) then 1 end) as matches from imported join expected using(id);
select id, data is null as is_sql_null, cast(data as varchar) as json_text from imported where id in (2,4) order by id;

-- The rejected file has a valid first row. Neither row may be inserted.
-- @regex("invalid input: json text", true)
load data local infile '$resources/load_data/issue_34268_invalid_json.csv' into table imported fields terminated by ',' enclosed by '"' escaped by '"' lines terminated by '\n' (id,@body) set data=nullif(@body,'');
select count(*) as total, max(id) as max_id from imported;
select 1 as connection_reusable;

set session sql_mode = @saved_sql_mode;
drop database issue_34268;
show databases like 'issue_34268';
