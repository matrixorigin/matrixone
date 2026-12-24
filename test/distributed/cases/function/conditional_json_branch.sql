-- Issue #31544. JSON null is a value, while a missing path is SQL NULL.
select ifnull(json_extract('{"a":null}', '$.a'), 'x') as json_null, ifnull(json_extract('{"a":7}', '$.a'), 'x') as present_value, ifnull(json_extract('{"a":1}', '$.zz'), 'x') as missing_value, if(json_extract('{"a":null}', '$.a'), 'y', 'n') as truth_value;
select coalesce(json_extract('{"a":null}', '$.a'), 'x') as coalesced, nullif(json_extract('{"a":null}', '$.a'), 'x') as compared, ifnull(null, 'x') as sql_null, ifnull('n', 'x') as plain_text;

drop database if exists issue31544_json_branches;
create database issue31544_json_branches;
use issue31544_json_branches;
create table docs (id int primary key, doc json);
insert into docs values (1, '{"a":null}'), (2, '{"a":7}'), (3, '{}'), (4, null), (5, '{"a":"abc"}');
select id, ifnull(json_extract(doc, '$.a'), 'x') as val, ifnull(json_extract(doc, '$.a'), 'x') is null as is_sql_null from docs order by id;
select id, if(id = 2, json_extract(doc, '$.a'), 'x') as picked, case when id = 1 then 'x' when id = 2 then 0 else json_extract(doc, '$.a') end as mixed from docs order by id;
-- Implicit JSON-to-text casts return the unquoted payload, even above 64 KiB.
select length(ifnull(cast(json_quote(repeat('a', 66560)) as json), 'x')) as json_bytes;
select if(true, cast('7' as json), cast('x' as binary(1)));
select case when true then cast('7' as json) when false then 0 else cast('x' as binary(1)) end;
drop database issue31544_json_branches;
