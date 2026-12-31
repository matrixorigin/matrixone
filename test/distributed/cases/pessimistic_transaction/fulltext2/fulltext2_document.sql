-- A malformed byte separates two valid spans without closing the byte gap.
drop database if exists ft2_document;
create database ft2_document;
use ft2_document;
set experimental_fulltext2_index = 1;
create table t (id bigint primary key, body text);
insert into t values (1,unhex('E4B8ADE69687E58886E8AF8DFFE6B58BE8AF95E695B0E68DAE')), (2,'中文分词测试数据');
create fulltext2 index ix on t(body) with parser gojieba;
select id from t where match(body) against('中文分词') order by id;
select id from t where match(body) against('测试数据') order by id;
select id from t where match(body) against('中文分词测试数据') order by id;
alter table t alter reindex ix fulltext2;
select id from t where match(body) against('测试数据') order by id;
drop database if exists ft2_document;
