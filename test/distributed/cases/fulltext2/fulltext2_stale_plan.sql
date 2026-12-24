-- A genuinely missing index still fails. The same statement must use a new
-- index after DDL. The two-CN test also pauses the already compiled SELECT.
drop database if exists ft2_stale_plan;
create database ft2_stale_plan;
use ft2_stale_plan;
set experimental_fulltext2_index = 1;
create table docs (id bigint primary key, body text);
insert into docs values (1,'haystack'), (2,'needle');
select id from docs where match(body) against('needle');
create fulltext2 index ft on docs(body);
select id from docs where match(body) against('needle');
select id from docs order by match(body) against('needle') desc, id limit 1;
drop database ft2_stale_plan;
