-- Exercise contiguous tokens and byte positions with variable-width primary keys.
drop database if exists ft2_single_segment;
create database ft2_single_segment;
use ft2_single_segment;
set experimental_fulltext2_index = 1;
drop table if exists docs;
create table docs(id varchar(100) primary key, body text, tag int);
insert into docs values ('aa','quick brown fox',1),('ab','quick blue brown',2),('ac','quick brown dog',3),('ad','lazy dog',4);
create fulltext2 index ft on docs(body) include(tag);
select tag from docs where match(body) against('quick brown') order by tag;
select tag from docs where match(body) against('quick brown fox') limit 1000;
select tag from docs where match(body) against('+quick +brown -fox' in boolean mode) order by tag;
select tag from docs where match(body) against('qui*' in boolean mode) order by tag;
select tag from docs where match(body) against('brown quick') order by tag;
drop table if exists docs;
drop database if exists ft2_single_segment;
