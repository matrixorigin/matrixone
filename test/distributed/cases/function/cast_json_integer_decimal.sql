-- An exact JSON integer casts to DECIMAL without a float64 round trip (issue #31669).
select cast(json_extract('{"n":9007199254740993}', '$.n') as decimal(38,0));
select cast(json_extract('{"n":9007199254740995}', '$.n') as decimal(38,0)), cast(json_extract('{"n":-9007199254740993}', '$.n') as decimal(38,0));
select cast(json_extract('{"n":9223372036854775807}', '$.n') as decimal(38,0)), cast(json_extract('{"n":18446744073709551615}', '$.n') as decimal(38,2));
select cast(json_extract('{"n":9007199254740993}', '$.n') as decimal(18,0)), cast(json_extract('{"n":12}', '$.n') as decimal(10,2));
select cast(json_extract('{"n":1.25}', '$.n') as decimal(10,2)), cast(json_extract('{"n":null}', '$.n') as decimal(10,2));
select cast(json_extract('{"n":123456}', '$.n') as decimal(5,0));
drop database if exists json_int_dec;
create database json_int_dec;
use json_int_dec;
create table json_numbers(id int primary key, doc json);
insert into json_numbers values (1,'{"n":9007199254740992}'), (2,'{"n":9007199254740993}');
select id, json_unquote(json_extract(doc,'$.n')) as original_value, cast(json_extract(doc,'$.n') as decimal(38,0)) as direct_cast from json_numbers order by id;
select cast(json_extract(doc,'$.n') as decimal(38,0)) as k, count(*) from json_numbers group by k order by k;
select cast(cast('1.5' as json) as decimal(50,2)) as j50, cast(cast('null' as json) as decimal(39,2)) as j39;
select id, cast(json_extract(doc,'$.n') as decimal(65,30)) as j65 from json_numbers order by id;
select cast(cast('true' as json) as decimal(50,2));
-- Quoted prices differing in the last digit must not match a rounded price (#36439).
create table json_price(id int primary key, doc json, touched int default 0);
insert into json_price(id,doc) values (1,'{"p":"1.123456789012345678901234567890"}'), (2,'{"p":"1.123456789012345678901234567891"}');
select id, json_type(json_extract(doc,'$.p')) as source_type, cast(json_extract(doc,'$.p') as decimal(38,30)) as direct_cast, cast(json_unquote(json_extract(doc,'$.p')) as decimal(38,30)) as text_control, cast(json_extract(doc,'$.p') as decimal(39,30)) as wider_control from json_price order by id;
update json_price set touched=1 where cast(json_extract(doc,'$.p') as decimal(38,30))=cast('1.123456789012345700000000000000' as decimal(38,30));
select id,touched from json_price order by id;
update json_price set touched=2 where cast(json_extract(doc,'$.p') as decimal(38,30))=cast('1.123456789012345678901234567891' as decimal(38,30));
select id,touched from json_price order by id;
select cast(json_extract('{"p":"9007199254740993.01"}','$.p') as decimal(18,2)) as exact_price;
drop database json_int_dec;
